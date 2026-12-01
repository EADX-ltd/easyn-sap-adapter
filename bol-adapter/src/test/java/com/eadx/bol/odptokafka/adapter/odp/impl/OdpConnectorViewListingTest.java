package com.eadx.bol.odptokafka.adapter.odp.impl;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import com.eadx.bol.odptokafka.adapter.common.FixedViewClassType;
import com.eadx.bol.odptokafka.adapter.dto.odp.sap.ViewDescription;
import com.eadx.bol.odptokafka.adapter.odp.OdpDataProvider;
import com.eadx.bol.odptokafka.adapter.odp.SapFunctionMissingException;
import com.eadx.bol.odptokafka.adapter.odp.TableViewFailure;
import com.eadx.bol.odptokafka.adapter.odp.ViewListing;
import com.eadx.bol.odptokafka.adapter.sample.SampleTable;
import com.eadx.bol.odptokafka.adapter.table.TableDefinition;
import com.eadx.bol.odptokafka.adapter.table.TestTableCatalogs;
import com.eadx.bol.odptokafka.common.exception.BolRuntimeConditionException;
import com.eadx.bol.odptokafka.common.exception.BolUpstreamErrorException;
import com.sap.conn.jco.JCoDestination;
import com.sap.conn.jco.JCoException;
import com.sap.conn.jco.JCoFunction;
import com.sap.conn.jco.JCoParameterList;
import com.sap.conn.jco.JCoRepository;
import com.sap.conn.jco.JCoTable;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.slf4j.LoggerFactory;

import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * Listing the views of every catalog table calls {@code ZGET_CDS_VIEW} once per table and keeps going when a
 * table's call fails: the failing table is reported with its exception, the other tables' views are returned. SAP is
 * Mockito doubles of the JCo destination, repository, function, parameter lists and the {@code ET_OUT} table. The WARN
 * lines of failing tables are read from a logback appender on the connector's logger. The catalog holds two tables:
 * the sample table and one test-only definition.
 */
class OdpConnectorViewListingTest {

    private static final String MODULE = "ZGET_CDS_VIEW";
    private static final String MESSAGE = "connection down in this test";
    private static final List<TableDefinition> TABLES =
            List.of(SampleTable.C_SALESORGANIZATIONDEX, new FixedViewClassType("TABLE_B", "TABLE_B_TOPIC"));

    private final Logger logger = (Logger) LoggerFactory.getLogger(OdpConnectorImpl.class);
    private final ListAppender<ILoggingEvent> appender = new ListAppender<>();

    private final AtomicReference<String> current = new AtomicReference<>();
    private OdpDataProvider provider;
    private JCoDestination destination;
    private JCoRepository repository;
    private JCoFunction function;

    @BeforeEach
    void sapDoubles() throws Exception {
        repository = mock(JCoRepository.class);
        function = mock(JCoFunction.class);
        JCoParameterList imports = mock(JCoParameterList.class);
        JCoParameterList tables = mock(JCoParameterList.class);
        JCoTable out = mock(JCoTable.class);
        when(repository.getFunction(MODULE)).thenReturn(function);
        when(function.getImportParameterList()).thenReturn(imports);
        when(function.getTableParameterList()).thenReturn(tables);
        doAnswer(inv -> {
            current.set(inv.getArgument(1));
            return null;
        }).when(imports).setValue(eq("I_VIEW"), anyString());
        when(tables.getTable("ET_OUT")).thenReturn(out);
        when(out.getNumRows()).thenReturn(1);
        when(out.getString("NODENAME")).thenAnswer(inv -> "ZVCI" + current.get());
        when(out.getString("DISPLAY_NAME")).thenReturn("display name in this test");
        when(out.getString("DESCRIPTION")).thenReturn("description in this test");
        destination = mock(JCoDestination.class);
        when(destination.getRepository()).thenReturn(repository);
        provider = mock(OdpDataProvider.class);
        when(provider.getDestination()).thenReturn(destination);
        when(provider.getJCoRepository()).thenReturn(repository);
    }

    @AfterEach
    void detachAppender() {
        logger.detachAppender(appender);
        appender.stop();
    }

    @Test
    @DisplayName("a table whose RFC call fails is reported; every other table's views are listed")
    void oneFailingTableLeavesTheOthersViews() throws Exception {
        String failing = TABLES.get(1).getTableName();
        doAnswer(inv -> {
            if (failing.equals(current.get())) {
                throw new JCoException(JCoException.JCO_ERROR_SYSTEM_FAILURE, "KEY", "failure in this test");
            }
            return null;
        }).when(function).execute(destination);

        ViewListing listing = connector().listViews();

        List<String> expected = TABLES.stream()
                .map(TableDefinition::getTableName)
                .filter(t -> !t.equals(failing))
                .toList();
        assertEquals(expected, listing.views().stream().map(ViewDescription::getTableName).toList(),
                "listing: views");
        assertEquals(1, listing.failures().size(), "listing: failures");
        TableViewFailure failure = listing.failures().get(0);
        assertEquals(failing, failure.tableName(), "failure: tableName");
        assertInstanceOf(BolUpstreamErrorException.class, failure.error(), "table " + failing + ": error");
        assertEquals(TABLES.size() - 1, listing.answeredTables(), "listing: answeredTables");
        assertFalse(listing.everyTableFailed(), "listing: everyTableFailed");
    }

    @Test
    @DisplayName("a table whose ZGET_CDS_VIEW lookup finds no module is reported as a missing function module")
    void missingFunctionModuleIsReportedForItsTable() throws Exception {
        String failing = TABLES.get(1).getTableName();
        AtomicInteger lookups = new AtomicInteger();
        when(repository.getFunction(MODULE)).thenAnswer(inv -> lookups.incrementAndGet() == 2 ? null : function);

        ViewListing listing = connector().listViews();

        assertEquals(1, listing.failures().size(), "listing: failures");
        TableViewFailure failure = listing.failures().get(0);
        assertEquals(failing, failure.tableName(), "failure: tableName");
        assertInstanceOf(SapFunctionMissingException.class, failure.error(), "table " + failing + ": error");
        assertTrue(String.valueOf(failure.error().getMessage()).contains(MODULE),
                "table " + failing + ": the failure does not name " + MODULE);
    }

    @Test
    @DisplayName("every table failing is reported table by table and flagged as every table failed")
    void everyTableFailingIsReported() {
        BolRuntimeConditionException down = BolRuntimeConditionException.withMessage("connection down in this test");
        when(provider.getDestination()).thenThrow(down);

        ViewListing listing = connector().listViews();

        assertTrue(listing.views().isEmpty(), "listing: views");
        assertEquals(TABLES.size(), listing.failures().size(), "listing: failures");
        for (TableViewFailure failure : listing.failures()) {
            assertSame(down, failure.error(), "table " + failure.tableName() + ": error");
        }
        assertTrue(listing.everyTableFailed(), "listing: everyTableFailed");
    }

    @Test
    @DisplayName("each failing table writes one WARN line naming the table and the exception's message")
    void everyFailingTableIsLoggedWithItsMessage() {
        when(provider.getDestination()).thenThrow(BolRuntimeConditionException.withMessage(MESSAGE));
        appender.start();
        logger.addAppender(appender);

        connector().listViews();

        List<ILoggingEvent> warnings = appender.list.stream().filter(event -> event.getLevel() == Level.WARN).toList();
        assertEquals(TABLES.size(), warnings.size(), "WARN events of the view list");
        for (TableDefinition definition : TABLES) {
            String table = definition.getTableName();
            List<String> lines = warnings.stream()
                    .map(ILoggingEvent::getFormattedMessage)
                    .filter(line -> line.contains("table " + table + " "))
                    .toList();
            assertEquals(1, lines.size(), "WARN lines of table " + table);
            assertTrue(lines.get(0).contains(MESSAGE), "WARN line of table " + table);
        }
    }

    private OdpConnectorImpl connector() {
        return new OdpConnectorImpl(provider,
                TestTableCatalogs.lazily(TestTableCatalogs.ofDefinitions(TABLES)));
    }
}
