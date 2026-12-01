package com.eadx.bol.odptokafka.app.replay;

import com.eadx.bol.odptokafka.common.exception.BolRuntimeException;
import com.eadx.bol.odptokafka.adapter.dto.odp.sap.ViewCreationDescription;
import com.eadx.bol.odptokafka.adapter.dto.odp.sap.ViewCreationStatus;
import com.eadx.bol.odptokafka.adapter.odp.OdpConnector;
import com.eadx.bol.odptokafka.adapter.odp.OdpDataProvider;
import com.eadx.bol.odptokafka.adapter.odp.impl.OdpConnectorImpl;
import com.eadx.bol.odptokafka.adapter.table.TestTableCatalogs;
import com.eadx.bol.odptokafka.adapter.odp.TableType;
import com.sap.conn.jco.JCoDestination;
import com.sap.conn.jco.JCoFunction;
import com.sap.conn.jco.JCoParameterList;
import com.sap.conn.jco.JCoRepository;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.DynamicTest;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestFactory;

import java.lang.reflect.Proxy;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * View creation through the real {@link OdpConnectorImpl} over a fake JCo function answering like
 * {@code ZCREATE_CDS}. The view name comes from export {@code EV_DDL_NAME} (trimmed, {@code $E} appended); status and
 * description come from export {@code EV_MESSAGE}; an unknown message fails with the message in the exception text.
 */
class ViewCreationReplayTest {

    private static final String TABLE = SampleRecording.TABLE;
    private static final String FUNCTION = "ZCREATE_CDS";
    /** The view ZCREATE_CDS answers for the table. */
    private static final String VIEW = "ZVCI" + TABLE;
    /** A CHAR export comes back padded with blanks. */
    private static final String DDL_NAME = VIEW + "     ";

    private final List<String> fetched = new ArrayList<>();
    private final Map<String, Object> imports = new LinkedHashMap<>();
    private String evDdlName;
    private String evMessage;
    private OdpConnector connector;

    private record Row(String message, ViewCreationStatus status, String view, String tableName, String description) {
    }

    private static final List<Row> ROWS = List.of(
            new Row("View Created Successfully   ", ViewCreationStatus.CREATED, VIEW + "$E", TABLE,
                    "View Created Successfully: " + TABLE),
            new Row("View Updated Successfully   ", ViewCreationStatus.UPDATED, VIEW + "$E", TABLE,
                    "View Updated Successfully: " + TABLE),
            new Row("No Change in Source Object   ", ViewCreationStatus.NOT_MODIFIED, VIEW + "$E", TABLE,
                    "No Change in Source Object: " + TABLE));

    @BeforeEach
    void setUp() {
        connector = new OdpConnectorImpl(provider(), TestTableCatalogs.lazily(TestTableCatalogs.ofDefinitions(List.of())));
        evDdlName = DDL_NAME;
    }

    @TestFactory
    @DisplayName("each ZCREATE_CDS status message maps to its view creation description")
    Stream<DynamicTest> eachStatusMessageMapsToItsDescription() {
        return ROWS.stream().map(row -> DynamicTest.dynamicTest("ZCREATE_CDS " + row.status(), () -> {
            evMessage = row.message();
            assertDescription(row, connector.createView(TABLE, TableType.TRANSACTIONAL));
        }));
    }

    @Test
    @DisplayName("the single-argument view creation reads the same answer")
    void singleArgumentViewCreationReadsTheSameAnswer() {
        Row row = ROWS.get(0);
        evMessage = row.message();
        ViewCreationDescription description = connector.createView(TABLE);
        assertDescription(row, description);
        assertEquals(TABLE, imports.get("IV_TABLE_NAME"), FUNCTION + " IV_TABLE_NAME");
        assertEquals(List.of(FUNCTION), fetched, FUNCTION + " functions fetched");
    }

    @Test
    @DisplayName("an unknown ZCREATE_CDS message fails with the message in its text")
    void unknownMessageFailsWithTheMessageInItsText() {
        evMessage = "Table not found in dictionary   ";
        BolRuntimeException e = assertThrows(BolRuntimeException.class, () -> connector.createView(TABLE, TableType.TRANSACTIONAL),
                FUNCTION + " EV_MESSAGE unknown");
        assertTrue(e.getMessage().contains("Table not found in dictionary"), "ZCREATE_CDS EV_MESSAGE in exception text");
    }

    private static void assertDescription(Row row, ViewCreationDescription actual) {
        assertAll(
                () -> assertEquals(row.status(), actual.getViewCreationStatus(), FUNCTION + " EV_MESSAGE status"),
                () -> assertEquals(row.view(), actual.getView(), FUNCTION + " EV_DDL_NAME view"),
                () -> assertEquals(row.tableName(), actual.getTableName(), FUNCTION + " IV_TABLE_NAME tableName"),
                () -> assertEquals(row.description(), actual.getDescription(), FUNCTION + " EV_MESSAGE description"));
    }

    private OdpDataProvider provider() {
        return proxy(OdpDataProvider.class, (px, name, a) -> switch (name) {
            case "getDestination" -> destination();
            default -> throw new UnsupportedOperationException("OdpDataProvider." + name);
        });
    }

    private JCoDestination destination() {
        return proxy(JCoDestination.class, (px, name, a) -> switch (name) {
            case "getRepository" -> repository();
            default -> throw new UnsupportedOperationException("JCoDestination." + name);
        });
    }

    private JCoRepository repository() {
        return proxy(JCoRepository.class, (px, name, a) -> {
            if (name.equals("getFunction")) {
                fetched.add((String) a[0]);
                return function();
            }
            throw new UnsupportedOperationException("JCoRepository." + name);
        });
    }

    private JCoFunction function() {
        JCoParameterList importList = proxy(JCoParameterList.class, (px, name, a) -> {
            if (name.equals("setValue") && a.length == 2 && a[0] instanceof String k
                    && (a[1] instanceof String || a[1] instanceof Character)) {
                imports.put(k, a[1]);
                return null;
            }
            throw new UnsupportedOperationException("JCoParameterList(import)." + name);
        });
        JCoParameterList exportList = proxy(JCoParameterList.class, (px, name, a) -> {
            if (name.equals("getString") && "EV_DDL_NAME".equals(a[0])) {
                return evDdlName;
            }
            if (name.equals("getString") && "EV_MESSAGE".equals(a[0])) {
                return evMessage;
            }
            throw new UnsupportedOperationException("JCoParameterList(export)." + name);
        });
        return proxy(JCoFunction.class, (px, name, a) -> switch (name) {
            case "getImportParameterList" -> importList;
            case "getExportParameterList" -> exportList;
            case "execute" -> null;
            default -> throw new UnsupportedOperationException("JCoFunction." + name);
        });
    }

    @FunctionalInterface
    private interface Handler {
        Object handle(Object proxy, String method, Object[] args) throws Throwable;
    }

    /** A proxy answering by method name; {@code toString}, {@code hashCode} and {@code equals} are answered here. */
    private static <T> T proxy(Class<T> type, Handler handler) {
        return type.cast(Proxy.newProxyInstance(ViewCreationReplayTest.class.getClassLoader(), new Class<?>[]{type},
                (px, m, a) -> switch (m.getName()) {
                    case "toString" -> "fake " + type.getSimpleName();
                    case "hashCode" -> System.identityHashCode(px);
                    case "equals" -> px == a[0];
                    default -> handler.handle(px, m.getName(), a == null ? new Object[0] : a);
                }));
    }
}
