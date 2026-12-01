package com.eadx.bol.odptokafka.app.replay;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import com.eadx.bol.odptokafka.common.exception.BolRuntimeException;
import com.eadx.bol.odptokafka.adapter.dto.odp.sap.TableDescription;
import com.eadx.bol.odptokafka.adapter.dto.odp.sap.ViewDescription;
import com.eadx.bol.odptokafka.adapter.odp.OdpDataProvider;
import com.eadx.bol.odptokafka.adapter.odp.impl.OdpConnectorImpl;
import com.eadx.bol.odptokafka.adapter.table.TestTableCatalogs;
import com.eadx.bol.odptokafka.adapter.odp.impl.OdpViewXsdImpl;
import com.eadx.bol.odptokafka.adapter.odp.TableType;
import com.sap.conn.jco.JCo;
import com.sap.conn.jco.JCoDestination;
import com.sap.conn.jco.JCoException;
import com.sap.conn.jco.JCoFunction;
import com.sap.conn.jco.JCoListMetaData;
import com.sap.conn.jco.JCoMetaData;
import com.sap.conn.jco.JCoParameterList;
import com.sap.conn.jco.JCoRecordMetaData;
import com.sap.conn.jco.JCoRepository;
import com.sap.conn.jco.JCoTable;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.DynamicTest;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestFactory;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.api.function.Executable;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.io.InputStream;
import java.lang.reflect.InvocationHandler;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Layer 3 connector and XSD fetch: the table list, the view lookups and the XSD fetch answered from a table built from
 * the sample recording (table names = the recording's table directories, view per table = the view the sample XSD's
 * file name states, a test-only table with no view, the sample XSD as the fetch's answer). Function metadata follows the lookups' interface;
 * the JCo function objects are real, only {@code execute} is answered by the test.
 */
@ExtendWith(NativeJcoLibrary.class)
class OdpConnectorReplayTest {

    /** A test-only table SAP has no view for. */
    private static final List<String> NO_VIEW = List.of("ZBOL_NO_VIEW");
    private static final String TABLE_TEXT = "stated table text";
    private static final String VIEW_DESCRIPTION = "stated view description";
    private static final String DDL_NAME = "STATED_DDL_NAME";
    private static final String XSD_SUFFIX = "$E.xsd";

    private List<String> tables;
    private final Map<String, String> viewByTable = new HashMap<>();
    private final Map<String, Path> xsdByView = new HashMap<>();
    /** When set, every {@code execute} throws it. */
    private JCoException failure;

    @BeforeEach
    void answers() throws IOException {
        try (Stream<Path> s = Files.list(SampleRecording.root())) {
            tables = s.filter(OdpConnectorReplayTest::holdsCalls).map(p -> p.getFileName().toString()).sorted().toList();
        }
        for (Path xsd : sampleXsds()) {
            String[] parts = xsd.getFileName().toString().split("__");
            if (!NO_VIEW.contains(parts[0])) {
                viewByTable.put(parts[0], parts[1].substring(0, parts[1].length() - XSD_SUFFIX.length()));
            }
        }
        for (Path raw : rawXsds()) {
            xsdByView.put(viewOf(raw), raw);
        }
    }

    @Test
    @DisplayName("L3-11 the table list from recorded answers")
    void tableList() {
        List<TableDescription> got = new OdpConnectorImpl(provider(), TestTableCatalogs.lazily(TestTableCatalogs.ofDefinitions(List.of()))).getTables("");
        assertEquals(List.of(SampleRecording.TABLE), tables, "tables of the sample recording");
        assertEquals(tables, got.stream().map(TableDescription::getName).toList(), "ZGET_TABLE_NAMES ET_OUT field TABNAME");
        assertTrue(got.stream().allMatch(t -> TABLE_TEXT.equals(t.getDescription())), "ZGET_TABLE_NAMES ET_OUT field DDTEXT");
    }

    @TestFactory
    @DisplayName("L3-11 view name and description of every table with a sample XSD")
    Stream<DynamicTest> viewOfEveryTable() throws IOException {
        assertEquals(tables.size(), viewByTable.size(), "tables with a sample XSD and a view");
        OdpConnectorImpl connector = new OdpConnectorImpl(provider(), TestTableCatalogs.lazily(TestTableCatalogs.ofDefinitions(List.of())));
        return viewByTable.keySet().stream().sorted().map(t -> DynamicTest.dynamicTest("L3-11 " + t, () -> {
            String sampleView = viewOfSampleXsd(t);
            List<ViewDescription> got = connector.getViewNameAndDescription(t);
            assertEquals(1, got.size(), "table " + t + " ZGET_CDS_VIEW ET_OUT rows");
            ViewDescription v = got.get(0);
            assertTrue(v.getView().startsWith("ZVCI"), "table " + t + " ZGET_CDS_VIEW ET_OUT field NODENAME is no ZVCI view");
            assertEquals(sampleView, v.getView(), "table " + t + " ZGET_CDS_VIEW ET_OUT field NODENAME");
            assertEquals(DDL_NAME, v.getAbapView(), "table " + t + " ZGET_CDS_VIEW ET_OUT field DISPLAY_NAME");
            assertEquals(t, v.getTableName(), "table " + t + " view table name");
            assertEquals(VIEW_DESCRIPTION, v.getDescription(), "table " + t + " ZGET_CDS_VIEW ET_OUT field DESCRIPTION");
        }));
    }

    @Test
    @DisplayName("L3-11 a non-Z view gets the default description")
    void nonZView() {
        String t = tables.get(0);
        viewByTable.put(t, "STATED_SAP_VIEW");
        List<ViewDescription> got = new OdpConnectorImpl(provider(), TestTableCatalogs.lazily(TestTableCatalogs.ofDefinitions(List.of()))).getViewNameAndDescription(t);
        assertEquals(1, got.size(), "table " + t + " ZGET_CDS_VIEW ET_OUT rows");
        assertEquals("STATED_SAP_VIEW", got.get(0).getView(), "table " + t + " ZGET_CDS_VIEW ET_OUT field NODENAME");
        assertEquals("Default SAP view for table : " + t, got.get(0).getDescription(), "table " + t + " view description");
    }

    @Test
    @DisplayName("L3-11 a lookup with no view is reported by table name")
    void noViewReported() {
        Logger logger = (Logger) LoggerFactory.getLogger(OdpConnectorImpl.class);
        ListAppender<ILoggingEvent> events = new ListAppender<>();
        events.start();
        logger.addAppender(events);
        try {
            OdpConnectorImpl connector = new OdpConnectorImpl(provider(), TestTableCatalogs.lazily(TestTableCatalogs.ofDefinitions(List.of())));
            for (String t : NO_VIEW) {
                assertTrue(connector.getViewNameAndDescription(t).isEmpty(), "table " + t + " ZGET_CDS_VIEW gave a view");
            }
            for (String t : NO_VIEW) {
                long named = events.list.stream()
                        .filter(e -> e.getLevel() == Level.WARN)
                        .filter(e -> e.getFormattedMessage().equals("no view for table " + t))
                        .count();
                assertEquals(1, named, "no WARN event names table " + t);
            }
        } finally {
            logger.detachAppender(events);
        }
    }

    @TestFactory
    @DisplayName("L3-12 the XSD fetch returns the recorded XSD of a view")
    Stream<DynamicTest> xsdOfEveryRecordedView() throws IOException {
        List<Path> raws = rawXsds();
        assertFalse(raws.isEmpty(), "no sample XSD");
        OdpViewXsdImpl xsd = new OdpViewXsdImpl(provider());
        return raws.stream().map(raw -> DynamicTest.dynamicTest("L3-12 " + viewOf(raw), () -> {
            try (InputStream in = xsd.fetchXsd(viewOf(raw))) {
                assertNotNull(in, "view " + viewOf(raw) + " ZGET_CDS_XSD field RV_XML missing");
                assertArrayEquals(Files.readAllBytes(raw), in.readAllBytes(),
                        "view " + viewOf(raw) + " ZGET_CDS_XSD field RV_XML differs from the raw XSD");
            }
        }));
    }

    @Test
    @DisplayName("L3-08 a JCo error in a lookup keeps group, key and cause")
    void jcoErrorInLookup() {
        failure = new JCoException(JCoException.JCO_ERROR_SYSTEM_FAILURE, "stated message");
        OdpConnectorImpl connector = new OdpConnectorImpl(provider(), TestTableCatalogs.lazily(TestTableCatalogs.ofDefinitions(List.of())));
        OdpViewXsdImpl xsd = new OdpViewXsdImpl(provider());
        String t = tables.get(0);
        assertSapError("ZGET_TABLE_NAMES", () -> connector.getTables(""));
        assertSapError("ZGET_CDS_VIEW", () -> connector.getViewNameAndDescription(t));
        assertSapError("ZGET_CDS_XSD", () -> xsd.fetchXsd("ZVCI" + t + "$E"));
    }

    @TestFactory
    @DisplayName("L3-08 a JCo error in view creation keeps group, key and cause")
    Stream<DynamicTest> jcoErrorInViewCreation() {
        failure = new JCoException(JCoException.JCO_ERROR_SYSTEM_FAILURE, "stated message");
        OdpConnectorImpl connector = new OdpConnectorImpl(provider(), TestTableCatalogs.lazily(TestTableCatalogs.ofDefinitions(List.of())));
        String t = tables.get(0);
        return Stream.of(
                DynamicTest.dynamicTest("L3-08 ZCREATE_CDS createView(table)",
                        () -> assertSapError("ZCREATE_CDS", () -> connector.createView(t))),
                DynamicTest.dynamicTest("L3-08 ZCREATE_CDS createView(table, master)",
                        () -> assertSapError("ZCREATE_CDS", () -> connector.createView(t, TableType.MASTER_DATA))));
    }

    private void assertSapError(String function, Executable call) {
        BolRuntimeException error = assertThrows(BolRuntimeException.class, call, function + " did not throw");
        assertNotNull(error.getCause(), function + " cause is null");
        assertSame(failure, error.getCause(), function + " cause is not the JCo error");
        assertEquals(String.valueOf(JCoException.JCO_ERROR_SYSTEM_FAILURE), error.getGroup(), function + " error lacks group");
        assertEquals(failure.getKey(), error.getKey(), function + " error lacks key");
    }

    // ---- the answer table behind real JCo functions ----

    private OdpDataProvider provider() {
        JCoRepository repository = proxy(JCoRepository.class, (px, m, a) -> {
            if (m.getName().equals("getFunction")) {
                return function((String) a[0]);
            }
            return objectMethod(px, m.getName(), a, "JCoRepository");
        });
        JCoDestination destination = proxy(JCoDestination.class, (px, m, a) -> m.getName().equals("getRepository")
                ? repository : objectMethod(px, m.getName(), a, "JCoDestination"));
        return proxy(OdpDataProvider.class, (px, m, a) -> switch (m.getName()) {
            case "getDestination" -> destination;
            case "getJCoRepository" -> repository;
            default -> objectMethod(px, m.getName(), a, "OdpDataProvider");
        });
    }

    private JCoFunction function(String name) {
        int imp = JCoListMetaData.IMPORT_PARAMETER | JCoListMetaData.OPTIONAL_PARAMETER;
        JCoFunction real = switch (name) {
            case "ZGET_TABLE_NAMES" -> JCo.createFunctionTemplate(name, field("I", "IV_TAB", JCoMetaData.TYPE_CHAR, 30, imp),
                    null, null, outTable("TABNAME", 30, "DDTEXT", 60), null).getFunction();
            case "ZGET_CDS_VIEW" -> JCo.createFunctionTemplate(name, field("I", "I_VIEW", JCoMetaData.TYPE_CHAR, 40, imp),
                    null, null, outTable("NODENAME", 40, "DISPLAY_NAME", 40, "DESCRIPTION", 60), null).getFunction();
            case "ZGET_CDS_XSD" -> JCo.createFunctionTemplate(name, field("I", "IV_VIEW", JCoMetaData.TYPE_CHAR, 40, imp),
                    field("E", "RV_XML", JCoMetaData.TYPE_XSTRING, 8, JCoListMetaData.EXPORT_PARAMETER),
                    null, null, null).getFunction();
            // ZCREATE_CDS: the imports OdpConnectorImpl sets; lengths stated; only reached with a failure set
            case "ZCREATE_CDS" -> JCo.createFunctionTemplate(name, createCdsImports(imp), null, null, null, null)
                    .getFunction();
            default -> throw new AssertionError("no recorded answer for function " + name);
        };
        return proxy(JCoFunction.class, (px, m, a) -> {
            if (!m.getName().equals("execute")) {
                try {
                    return m.invoke(real, a);
                } catch (InvocationTargetException e) {
                    throw e.getCause();
                }
            }
            if (failure != null) {
                throw failure;
            }
            answer(name, real);
            return null;
        });
    }

    private void answer(String name, JCoFunction f) throws IOException {
        JCoParameterList in = f.getImportParameterList();
        switch (name) {
            case "ZGET_TABLE_NAMES" -> {
                String prefix = in.getString("IV_TAB");
                JCoTable out = f.getTableParameterList().getTable("ET_OUT");
                for (String t : tables) {
                    if (t.startsWith(prefix == null ? "" : prefix)) {
                        out.appendRow();
                        out.setValue("TABNAME", t);
                        out.setValue("DDTEXT", TABLE_TEXT);
                    }
                }
            }
            case "ZGET_CDS_VIEW" -> {
                String view = viewByTable.get(in.getString("I_VIEW"));
                if (view != null) {
                    JCoTable out = f.getTableParameterList().getTable("ET_OUT");
                    out.appendRow();
                    out.setValue("NODENAME", view);
                    out.setValue("DISPLAY_NAME", DDL_NAME);
                    out.setValue("DESCRIPTION", VIEW_DESCRIPTION);
                }
            }
            case "ZGET_CDS_XSD" -> {
                Path raw = xsdByView.get(in.getString("IV_VIEW"));
                if (raw == null) {
                    throw new AssertionError("no recorded ZGET_CDS_XSD answer for the view asked");
                }
                f.getExportParameterList().setValue("RV_XML", Files.readAllBytes(raw));
            }
            default -> throw new AssertionError("no recorded answer for function " + name);
        }
    }

    private static JCoListMetaData field(String list, String name, int type, int length, int flags) {
        JCoListMetaData lm = JCo.createListMetaData(list);
        int unicode = type == JCoMetaData.TYPE_CHAR ? length * 2 : length;
        lm.add(name, type, length, unicode, 0, null, null, flags, null, null);
        lm.lock();
        return lm;
    }

    private static JCoListMetaData createCdsImports(int flags) {
        JCoListMetaData lm = JCo.createListMetaData("I");
        lm.add("IV_TABLE_NAME", JCoMetaData.TYPE_CHAR, 30, 60, 0, null, null, flags, null, null);
        lm.add("IV_MASTER", JCoMetaData.TYPE_CHAR, 1, 2, 0, null, null, flags, null, null);
        lm.lock();
        return lm;
    }

    /** Table parameter {@code ET_OUT} of CHAR fields, given as name, length pairs. */
    private static JCoListMetaData outTable(Object... nameLength) {
        JCoRecordMetaData rm = JCo.createRecordMetaData("ET_OUT_ROW");
        int o1 = 0;
        int o2 = 0;
        for (int i = 0; i < nameLength.length; i += 2) {
            int len = (Integer) nameLength[i + 1];
            rm.add((String) nameLength[i], JCoMetaData.TYPE_CHAR, len, o1, len * 2, o2, 0, null, null, null);
            o1 += len;
            o2 += len * 2;
        }
        rm.setRecordLength(o1, o2);
        rm.lock();
        JCoListMetaData lm = JCo.createListMetaData("T");
        lm.add(OdpConnectorImpl.SAP_CONNECTOR_ET_OUT, JCoMetaData.TYPE_TABLE, rm, JCoListMetaData.OPTIONAL_PARAMETER);
        lm.lock();
        return lm;
    }

    private static <T> T proxy(Class<T> type, InvocationHandler handler) {
        return type.cast(
                Proxy.newProxyInstance(OdpConnectorReplayTest.class.getClassLoader(), new Class<?>[]{type}, handler));
    }

    private static Object objectMethod(Object px, String method, Object[] a, String type) {
        return switch (method) {
            case "toString" -> "Replay" + type;
            case "hashCode" -> System.identityHashCode(px);
            case "equals" -> px == a[0];
            default -> throw new UnsupportedOperationException(type + "." + method);
        };
    }

    // ---- the independent sources ----

    /** The sample XSDs {@code <TABLE>__<VIEW>$E.xsd}, hand-written from the sample's field list. */
    private static List<Path> sampleXsds() throws IOException {
        try (Stream<Path> s = Files.list(SampleRecording.root().resolve("xsd"))) {
            return s.filter(p -> p.getFileName().toString().endsWith(XSD_SUFFIX)).sorted().toList();
        }
    }

    /** The view named by the sample XSD {@code <TABLE>__<VIEW>$E.xsd} of a table. */
    private static String viewOfSampleXsd(String table) throws IOException {
        String file = sampleXsds().stream().map(p -> p.getFileName().toString())
                .filter(n -> n.startsWith(table + "__")).findFirst()
                .orElseThrow(() -> new AssertionError("table " + table + " has no sample XSD"));
        return file.substring(table.length() + 2, file.length() - XSD_SUFFIX.length());
    }

    /** The XSDs the fetch answers with: the sample XSDs as they are. */
    private static List<Path> rawXsds() throws IOException {
        return sampleXsds();
    }

    /** A table directory of the recording: it holds recorded call files. */
    private static boolean holdsCalls(Path dir) {
        if (!Files.isDirectory(dir)) {
            return false;
        }
        try (Stream<Path> s = Files.list(dir)) {
            return s.anyMatch(p -> p.getFileName().toString().matches("\\d{4}-.*\\.json(\\.gz)?"));
        } catch (IOException e) {
            throw new java.io.UncheckedIOException(e);
        }
    }

    /** {@code <TABLE>__<VIEW>.xsd} gives {@code <VIEW>}. */
    private static String viewOf(Path xsd) {
        String n = xsd.getFileName().toString();
        return n.substring(n.indexOf("__") + 2, n.length() - ".xsd".length());
    }
}
