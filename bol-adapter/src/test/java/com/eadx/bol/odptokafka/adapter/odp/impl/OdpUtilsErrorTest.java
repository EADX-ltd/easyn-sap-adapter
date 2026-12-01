package com.eadx.bol.odptokafka.adapter.odp.impl;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import com.eadx.bol.odptokafka.adapter.odp.SapFunctionMissingException;
import com.eadx.bol.odptokafka.common.exception.BolRuntimeException;
import com.sap.conn.jco.JCoException;
import com.sap.conn.jco.JCoFunction;
import com.sap.conn.jco.JCoRepository;
import com.sap.conn.jco.JCoTable;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.slf4j.LoggerFactory;

import java.util.List;
import java.util.function.Function;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * The error paths of {@link OdpUtils}: a JCo error turned into the product's exception with SAP's group and key, a
 * missing function module named with its table, and the check of an {@code ET_RETURN} table that fails the call on its
 * first E or A row and only logs the other rows. The repository and the tables are mocks of the JCo boundary; the JCo
 * error is a real {@link JCoException}, which needs no native library.
 */
class OdpUtilsErrorTest {

    private static final String FUNCTION = "Z_FUNC";

    private static final String TABLE = "T001";

    private final Logger logger = (Logger) LoggerFactory.getLogger(OdpUtils.class);

    private final ListAppender<ILoggingEvent> appender = new ListAppender<>();

    @BeforeEach
    void attachAppender() {
        appender.start();
        logger.addAppender(appender);
    }

    @AfterEach
    void detachAppender() {
        logger.detachAppender(appender);
        appender.stop();
    }

    @Test
    @DisplayName("sapError wraps the JCo error with its key and message")
    void sapErrorWrapsTheJcoError() {
        JCoException jcoException = new JCoException(JCoException.JCO_ERROR_COMMUNICATION, "KEY", "test message");
        String group = String.valueOf(JCoException.JCO_ERROR_COMMUNICATION);

        BolRuntimeException error = OdpUtils.sapError(jcoException);

        assertEquals(group, error.getGroup(), "group of the exception OdpUtils.sapError returns");
        assertEquals("KEY", error.getKey(), "key of the exception OdpUtils.sapError returns");
        assertEquals("SAP error group " + group + " key KEY: " + jcoException.getMessage(), error.getMessage(),
                "message of the exception OdpUtils.sapError returns");
        assertSame(jcoException, error.getCause(), "cause of the exception OdpUtils.sapError returns");
    }

    @Test
    @DisplayName("sapError with context names the context")
    void sapErrorWithContextNamesTheContext() {
        JCoException jcoException = new JCoException(JCoException.JCO_ERROR_COMMUNICATION, "KEY", "test message");
        String group = String.valueOf(JCoException.JCO_ERROR_COMMUNICATION);

        BolRuntimeException error = OdpUtils.sapError("creating view " + TABLE, jcoException);

        assertEquals(group, error.getGroup(), "group of the exception OdpUtils.sapError(context, e) returns");
        assertEquals("KEY", error.getKey(), "key of the exception OdpUtils.sapError(context, e) returns");
        assertEquals("SAP error group " + group + " key KEY: creating view " + TABLE + ": " + jcoException.getMessage(),
                error.getMessage(), "message of the exception OdpUtils.sapError(context, e) returns");
        assertSame(jcoException, error.getCause(), "cause of the exception OdpUtils.sapError(context, e) returns");
    }

    @Test
    @DisplayName("requireFunction fails naming function and table when the repository has none")
    void requireFunctionFailsWhenTheRepositoryHasNone() throws JCoException {
        JCoRepository repository = mock(JCoRepository.class);
        when(repository.getFunction(FUNCTION)).thenReturn(null);

        SapFunctionMissingException error = assertThrows(SapFunctionMissingException.class,
                () -> OdpUtils.requireFunction(repository, FUNCTION, TABLE));

        assertEquals("SAP function module " + FUNCTION + " not found (table " + TABLE + ")", error.getMessage(),
                "message of the missing function module failure");
    }

    @Test
    @DisplayName("requireFunction returns the function the repository has")
    void requireFunctionReturnsTheFunction() throws JCoException {
        JCoRepository repository = mock(JCoRepository.class);
        JCoFunction function = mock(JCoFunction.class);
        when(repository.getFunction(FUNCTION)).thenReturn(function);

        assertSame(function, OdpUtils.requireFunction(repository, FUNCTION, TABLE),
                "function module requireFunction returns");
    }

    @Test
    @DisplayName("checkReturn throws on an error row naming function and table")
    void checkReturnThrowsOnAnErrorRow() {
        JCoTable etReturn = table(
                new SapReturnRow(" ", null, null, null),
                new SapReturnRow("W", "warning text", "WC", "002"),
                new SapReturnRow("E", "error text", "EC", "003"));

        BolRuntimeException error = assertThrows(BolRuntimeException.class,
                () -> OdpUtils.checkReturn(etReturn, FUNCTION, TABLE));

        assertEquals("SAP error group EC key 003: " + FUNCTION + " for " + TABLE
                        + ": [W] warning text | [E] error text", error.getMessage(),
                "message of the ET_RETURN failure: function, table and every non-blank row");
        assertEquals("EC", error.getGroup(), "group of the ET_RETURN failure: ID of the first E row");
        assertEquals("003", error.getKey(), "key of the ET_RETURN failure: NUMBER of the first E row");
        assertNull(error.getCause(), "cause of the ET_RETURN failure");
    }

    @Test
    @DisplayName("checkReturn throws on an abort row")
    void checkReturnThrowsOnAnAbortRow() {
        JCoTable etReturn = table(new SapReturnRow("A", "abort text", "AC", "004"));

        BolRuntimeException error = assertThrows(BolRuntimeException.class,
                () -> OdpUtils.checkReturn(etReturn, FUNCTION, TABLE));

        assertEquals("AC", error.getGroup(), "group of the ET_RETURN failure: ID of the A row");
        assertEquals("004", error.getKey(), "key of the ET_RETURN failure: NUMBER of the A row");
    }

    @Test
    @DisplayName("checkReturn passes on a success row and logs a warning row as a warning")
    void checkReturnPassesOnASuccessRow() {
        JCoTable etReturn = table(
                new SapReturnRow("S", "success text", "SC", "005"),
                new SapReturnRow("W", "warning text", "WC", "006"));

        assertDoesNotThrow(() -> OdpUtils.checkReturn(etReturn, FUNCTION, TABLE), "checkReturn on S and W rows");

        List<Level> levels = appender.list.stream().map(ILoggingEvent::getLevel).toList();
        assertEquals(List.of(Level.INFO, Level.WARN), levels, "levels of the ET_RETURN log events, S row then W row");
    }

    private static JCoTable table(SapReturnRow first, SapReturnRow... rest) {
        JCoTable table = mock(JCoTable.class);
        when(table.getNumRows()).thenReturn(1 + rest.length);
        when(table.getString("TYPE")).thenReturn(first.type(), column(rest, SapReturnRow::type));
        when(table.getString("MESSAGE")).thenReturn(first.message(), column(rest, SapReturnRow::message));
        when(table.getString("ID")).thenReturn(first.id(), column(rest, SapReturnRow::id));
        when(table.getString("NUMBER")).thenReturn(first.number(), column(rest, SapReturnRow::number));
        return table;
    }

    private static String[] column(SapReturnRow[] rows, Function<SapReturnRow, String> field) {
        String[] values = new String[rows.length];
        for (int i = 0; i < rows.length; i++) {
            values[i] = field.apply(rows[i]);
        }
        return values;
    }
}
