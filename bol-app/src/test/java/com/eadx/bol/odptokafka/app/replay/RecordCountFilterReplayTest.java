package com.eadx.bol.odptokafka.app.replay;

import com.eadx.bol.odptokafka.common.exception.BolRuntimeException;
import com.eadx.bol.odptokafka.adapter.odp.OdpDataProvider;
import com.eadx.bol.odptokafka.adapter.odp.impl.OdpConnectorImpl;
import com.eadx.bol.odptokafka.adapter.table.TestTableCatalogs;
import com.eadx.bol.odptokafka.adapter.service.base.AbstractOdpService;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.sap.conn.jco.JCoDestination;
import com.sap.conn.jco.JCoFunction;
import com.sap.conn.jco.JCoParameterList;
import com.sap.conn.jco.JCoRepository;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.DynamicTest;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestFactory;

import java.io.IOException;
import java.lang.reflect.Proxy;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The record count of the sample table through its real service and the real {@link OdpConnectorImpl}, over a
 * fake JCo function that records which functions were fetched and which imports were set. Only a structured filter
 * validated against the table's fields reaches {@code IV_CONDITION}.
 */
class RecordCountFilterReplayTest {

    private static final String TABLE = SampleRecording.TABLE;
    /** The sample table's Avro schema, whose fields are the table's fields. */
    private static final Path AVSC = Paths.get("..", "bol-adapter", "src", "main", "avro", "C_SalesOrganizationDEX.avsc");
    private static final String FUNCTION = "ZGET_TABLE_RECORDS";
    private static final String WHERE = "table " + TABLE + " " + FUNCTION + " ";

    private final List<String> fetched = new ArrayList<>();
    private final Map<String, String> imports = new LinkedHashMap<>();
    /** The value SAP answers in export {@code RV_RECORDS}. */
    private long recordCount = 7L;
    private AbstractOdpService<?, ?, ?> service;

    @BeforeEach
    void setUp() throws Exception {
        OdpDataProvider provider = provider();
        OdpReplayRig rig = OdpReplayRig.of(TABLE, provider, "1000",
                OdpReplayRig.Ports.connector(new OdpConnectorImpl(provider, TestTableCatalogs.lazily(TestTableCatalogs.ofDefinitions(List.of())))));
        service = rig.service();
    }

    @Test
    @DisplayName("a valid filter reaches ZGET_TABLE_RECORDS as the expected condition")
    void validFilterReachesSap() {
        assertEquals(7L, service.getSapRecordCount("SALESORGANIZATION", "EQ", "0001"), WHERE + "RV_RECORDS");
        assertEquals(List.of(FUNCTION), fetched, WHERE + "functions fetched");
        assertEquals(Map.of("IV_TABLE", TABLE, "IV_CONDITION", "SALESORGANIZATION = '0001'"), imports, WHERE + "IV_CONDITION");
    }

    @Test
    @DisplayName("no filter sets no IV_CONDITION")
    void noFilterSetsNoCondition() {
        assertEquals(7L, service.getSapRecordCount(), WHERE + "RV_RECORDS");
        assertEquals(Map.of("IV_TABLE", TABLE), imports, WHERE + "IV_CONDITION");
    }

    @Test
    @DisplayName("a record count above Integer.MAX_VALUE is read without overflow")
    void recordCountAboveIntRangeIsReadWithoutOverflow() {
        recordCount = 3_000_000_000L;
        assertEquals(3_000_000_000L, service.getSapRecordCount(), WHERE + "RV_RECORDS");
    }

    @Test
    @DisplayName("a field not in the table is rejected before any SAP call")
    void unknownFieldIsRejected() {
        assertThrows(BolRuntimeException.class, () -> service.getSapRecordCount("NOPE", "EQ", "1"), WHERE + "IV_CONDITION");
        assertTrue(fetched.isEmpty(), WHERE + "no function fetched");
    }

    @Test
    @DisplayName("a condition passed as the field is rejected before any SAP call")
    void conditionAsFieldIsRejected() {
        assertThrows(BolRuntimeException.class, () -> service.getSapRecordCount("1 = 1 OR 1 = 1", "EQ", "1"),
                WHERE + "IV_CONDITION");
        assertTrue(fetched.isEmpty(), WHERE + "no function fetched");
    }

    @TestFactory
    @DisplayName("every field of the sample's Avro schema is accepted")
    Stream<DynamicTest> everySchemaFieldIsAccepted() throws IOException {
        List<String> fields = schemaFields();
        assertFalse(fields.isEmpty(), "table " + TABLE + " Avro schema fields");
        return fields.stream().map(f -> DynamicTest.dynamicTest(f, () -> {
            imports.clear();
            fetched.clear();
            assertEquals(7L, service.getSapRecordCount(f, "EQ", "X"), WHERE + "RV_RECORDS");
            assertEquals(f + " = 'X'", imports.get("IV_CONDITION"), WHERE + "IV_CONDITION");
        }));
    }

    /** The field names of the sample table's Avro schema. */
    private static List<String> schemaFields() throws IOException {
        JsonNode schema = new ObjectMapper().readTree(Files.readString(AVSC, StandardCharsets.UTF_8));
        List<String> names = new ArrayList<>();
        schema.get("fields").forEach(f -> names.add(f.get("name").asText()));
        return names;
    }

    private OdpDataProvider provider() {
        return proxy(OdpDataProvider.class, (px, name, a) -> switch (name) {
            case "getDestination" -> proxy(JCoDestination.class, (p, n, args) -> {
                throw new UnsupportedOperationException("JCoDestination." + n);
            });
            case "getJCoRepository" -> repository();
            case "initConnection", "setDestinationDataEventListener" -> null;
            case "supportsEvents" -> false;
            case "getDestinationProperties" -> null;
            default -> throw new UnsupportedOperationException("OdpDataProvider." + name);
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
            if (name.equals("setValue") && a.length == 2 && a[0] instanceof String k && a[1] instanceof String v) {
                imports.put(k, v);
                return null;
            }
            throw new UnsupportedOperationException("JCoParameterList(import)." + name);
        });
        JCoParameterList exportList = proxy(JCoParameterList.class, (px, name, a) -> {
            if (name.equals("getInt") && "RV_RECORDS".equals(a[0])) {
                return Math.toIntExact(recordCount);
            }
            if (name.equals("getLong") && "RV_RECORDS".equals(a[0])) {
                return recordCount;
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
        return type.cast(Proxy.newProxyInstance(RecordCountFilterReplayTest.class.getClassLoader(), new Class<?>[]{type},
                (px, m, a) -> switch (m.getName()) {
                    case "toString" -> "fake " + type.getSimpleName();
                    case "hashCode" -> System.identityHashCode(px);
                    case "equals" -> px == a[0];
                    default -> handler.handle(px, m.getName(), a == null ? new Object[0] : a);
                }));
    }
}
