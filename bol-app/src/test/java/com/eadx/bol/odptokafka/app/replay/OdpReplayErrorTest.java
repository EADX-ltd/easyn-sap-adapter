package com.eadx.bol.odptokafka.app.replay;

import com.eadx.bol.odptokafka.common.exception.BolRuntimeException;
import com.eadx.bol.odptokafka.adapter.odp.OdpDataProvider;
import com.eadx.bol.odptokafka.adapter.service.base.OdpLoadException;
import com.eadx.bol.odptokafka.adapter.service.base.OdpService;
import com.eadx.bol.odptokafka.app.replay.EtReturnRows.SapMessage;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.sap.conn.jco.JCoException;
import com.sap.conn.jco.JCoRepository;
import com.sap.conn.jco.JCoTable;
import org.apache.commons.lang3.exception.ExceptionUtils;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.DynamicTest;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestFactory;
import org.junit.jupiter.api.extension.ExtendWith;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.stream.Stream;

import static com.eadx.bol.odptokafka.app.replay.EtReturnRows.errorRows;
import static com.eadx.bol.odptokafka.app.replay.EtReturnRows.first;
import static com.eadx.bol.odptokafka.app.replay.EtReturnRows.withEtReturnRows;
import static com.eadx.bol.odptokafka.app.replay.EtReturnRows.withTwoFetchPages;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Layer 3 error path on the sample recording: in-memory variants of it whose RESET, OPEN or FETCH carries an
 * {@code ET_RETURN} E row, as SAP answers a table it cannot serve, and a JCo error raised by the Replay. The error the
 * load reports keeps SAP's message, group and key.
 */
@ExtendWith(NativeJcoLibrary.class)
class OdpReplayErrorTest {

    private static final String RESET = "RODPS_REPL_ODP_RESET";
    private static final String OPEN = "RODPS_REPL_ODP_OPEN";

    @TestFactory
    @DisplayName("L3-08 an ET_RETURN E row at each call SAP could not serve")
    Stream<DynamicTest> etReturnErrorAtEachCall() {
        String table = SampleRecording.TABLE;
        return Stream.of(RESET, OPEN, OdpCallRecords.FETCH).map(function -> DynamicTest.dynamicTest("L3-08 " + function,
                () -> verifyFailed(withEtReturnRows(SampleRecording.calls(), function,
                        new SapMessage("E", "ZT01", "006", "stated failure of " + function),
                        new SapMessage("A", "ZT01", "007", "stated abort of " + function)), table)));
    }

    @Test
    @DisplayName("L3-08 a JCo error at OPEN keeps group, key and cause")
    void jcoErrorAtOpen() throws Exception {
        String table = SampleRecording.TABLE;
        List<OdpCallRecords.Call> calls = SampleRecording.calls();
        OdpCallRecords.Call open = first(calls, OPEN, table);
        ((ObjectNode) open.json()).put("error", "stated failure");

        OdpReplayRig rig = OdpReplayRig.of(table, new ReplayOdpDataProvider(calls).provider(),
                OdpReplayRig.recordedPackageSize(calls));
        rig.service().resetDelta();
        String error = assertLoadFails(rig, table, "a failed OPEN");

        assertTrue(rig.template().sent.isEmpty(), "table " + table + ": the load produced records");
        assertNotNull(error, "table " + table + ": the load reports no error");
        assertTrue(error.contains("group " + JCoException.JCO_ERROR_SYSTEM_FAILURE), "error lacks group");
        assertTrue(error.contains("key " + new JCoException(JCoException.JCO_ERROR_SYSTEM_FAILURE, "x").getKey()),
                "error lacks key");
        assertTrue(error.contains("Caused by: com.sap.conn.jco.JCoException"), "error lacks the chained JCo cause");
    }

    @Test
    @DisplayName("L3-08 an ET_RETURN error after served pages fails the load")
    void etReturnErrorAfterServedPages() throws Exception {
        String table = SampleRecording.TABLE;
        List<OdpCallRecords.Call> all = withTwoFetchPages(SampleRecording.calls());
        List<OdpCallRecords.Call> fetches = all.stream().filter(c -> c.function().equals(OdpCallRecords.FETCH)).toList();
        int firstData = -1;
        for (int i = 0; i < fetches.size(); i++) {
            if (!OdpCallRecords.rows(List.of(fetches.get(i))).isEmpty()) {
                firstData = i;
                break;
            }
        }
        assertTrue(firstData >= 0 && firstData + 1 < fetches.size(),
                "table " + table + ": no " + OdpCallRecords.FETCH + " record after the first data page");
        OdpCallRecords.Call failing = fetches.get(firstData + 1);
        int k = firstData + 2; // 1-based ordinal of the failing FETCH among the FETCH calls
        List<OdpCallRecords.Call> calls = new ArrayList<>(all.subList(0, all.indexOf(failing) + 1));
        calls.add(first(all, "RODPS_REPL_ODP_CLOSE", table));

        ReplayOdpDataProvider replay = new ReplayOdpDataProvider(calls);
        int[] fetched = {0};
        boolean[] injected = {false};
        replay.afterFill = f -> {
            if (f.getName().equals(OdpCallRecords.FETCH) && ++fetched[0] == k) {
                JCoTable ret = f.getTableParameterList().getTable("ET_RETURN");
                ret.appendRow();
                ret.setValue("TYPE", "E");
                ret.setValue("ID", "ZT01");
                ret.setValue("NUMBER", "001");
                ret.setValue("MESSAGE", "stated fetch failure");
                injected[0] = true;
            }
        };
        OdpReplayRig rig = OdpReplayRig.of(table, replay.provider(), OdpReplayRig.recordedPackageSize(all));
        rig.service().resetDelta();
        String error = assertLoadFails(rig, table, "an ET_RETURN error on a later page");

        assertTrue(injected[0], "table " + table + ": no FETCH after the first data page was served");
        assertNotNull(error, "table " + table + ": the load reports no error");
        assertTrue(error.contains("stated fetch failure"), "table " + table + " ET_RETURN field MESSAGE missing from the error");
        assertTrue(error.contains("group ZT01"), "table " + table + " ET_RETURN field ID missing from the error");
        assertTrue(error.contains("key 001"), "table " + table + " ET_RETURN field NUMBER missing from the error");
    }

    @Test
    @DisplayName("L3-08 a fetch without an ET_RETURN error returns the full row count")
    void fetchWithoutEtReturnErrorReturnsFullCount() throws Exception {
        String table = SampleRecording.TABLE;
        List<OdpCallRecords.Call> all = withTwoFetchPages(SampleRecording.calls());

        OdpReplayRig rig = OdpReplayRig.of(table, new ReplayOdpDataProvider(all).provider(),
                OdpReplayRig.recordedPackageSize(all));
        rig.service().resetDelta();
        long returned = rig.service().loadBatches(OdpService.ExtractionMode.D);

        assertEquals(OdpCallRecords.rows(all).size(), returned,
                "table " + table + ": count returned by loadBatches vs rows in the pages");
        assertTrue(rig.service().getError().isEmpty(), "table " + table + ": the load reports an error");
    }

    @TestFactory
    @DisplayName("L3-08 a JCo error at each load call site keeps group, key and cause")
    Stream<DynamicTest> jcoErrorAtEachLoadSite() {
        String table = SampleRecording.TABLE;
        Path dir = SampleRecording.dir();
        return Stream.of(
                DynamicTest.dynamicTest("L3-08 " + RESET + " execute fails", () -> resetFails(dir, table)),
                DynamicTest.dynamicTest("L3-08 " + OdpCallRecords.FETCH + " execute fails", () -> fetchFails(dir, table)),
                DynamicTest.dynamicTest("L3-08 JCoRepository.getFunction fails", () -> getFunctionFails(dir, table)));
    }

    /** {@code resetDelta}: the recorded RESET call answers with a JCo error. */
    private static void resetFails(Path dir, String table) throws Exception {
        List<OdpCallRecords.Call> calls = OdpCallRecords.calls(dir);
        ((ObjectNode) first(calls, RESET, table).json()).put("error", "stated failure");
        OdpReplayRig rig = OdpReplayRig.of(table, new ReplayOdpDataProvider(calls).provider(),
                OdpReplayRig.recordedPackageSize(calls));

        BolRuntimeException error = assertThrows(BolRuntimeException.class, () -> rig.service().resetDelta(),
                "table " + table + ": a failed " + RESET + " did not throw");
        assertJcoError(RESET, error, null);
    }

    /** {@code getRemoteBatch}: the first recorded FETCH answers with a JCo error; the record then closes. */
    private static void fetchFails(Path dir, String table) throws Exception {
        List<OdpCallRecords.Call> all = OdpCallRecords.calls(dir);
        OdpCallRecords.Call fetch = first(all, OdpCallRecords.FETCH, table);
        List<OdpCallRecords.Call> calls = new ArrayList<>(all.subList(0, all.indexOf(fetch) + 1));
        calls.add(first(all, "RODPS_REPL_ODP_CLOSE", table));
        ((ObjectNode) fetch.json()).put("error", "stated failure");
        OdpReplayRig rig = OdpReplayRig.of(table, new ReplayOdpDataProvider(calls).provider(),
                OdpReplayRig.recordedPackageSize(all));
        rig.service().resetDelta();
        String error = assertLoadFails(rig, table, "a failed FETCH");

        assertTrue(rig.template().sent.isEmpty(), "table " + table + ": the load produced records");
        assertNotNull(error, "table " + table + ": the load reports no error");
        assertTrue(error.contains("replayed failure of " + OdpCallRecords.FETCH), "error does not come from the FETCH");
        assertTrue(error.contains("group " + JCoException.JCO_ERROR_SYSTEM_FAILURE), "FETCH error lacks group");
        assertTrue(error.contains("key " + statedKey()), "FETCH error lacks key");
        assertTrue(error.contains("Caused by: com.sap.conn.jco.JCoException"), "FETCH error lacks the chained JCo cause");
    }

    /** {@code createJcoFunction}: the repository cannot hand out the function. */
    private static void getFunctionFails(Path dir, String table) throws Exception {
        List<OdpCallRecords.Call> calls = OdpCallRecords.calls(dir);
        OdpDataProvider replay = new ReplayOdpDataProvider(calls).provider();
        JCoException failure = new JCoException(JCoException.JCO_ERROR_SYSTEM_FAILURE, "stated failure");
        JCoRepository repository = (JCoRepository) Proxy.newProxyInstance(OdpReplayErrorTest.class.getClassLoader(),
                new Class<?>[]{JCoRepository.class}, (px, m, a) -> {
                    if (m.getName().equals("getFunction")) {
                        throw failure;
                    }
                    throw new UnsupportedOperationException("JCoRepository." + m.getName());
                });
        OdpDataProvider provider = (OdpDataProvider) Proxy.newProxyInstance(OdpReplayErrorTest.class.getClassLoader(),
                new Class<?>[]{OdpDataProvider.class}, (px, m, a) -> {
                    if (m.getName().equals("getJCoRepository")) {
                        return repository;
                    }
                    try {
                        return m.invoke(replay, a);
                    } catch (InvocationTargetException e) {
                        throw e.getCause();
                    }
                });
        OdpReplayRig rig = OdpReplayRig.of(table, provider, OdpReplayRig.recordedPackageSize(calls));

        BolRuntimeException error = assertThrows(BolRuntimeException.class, () -> rig.service().resetDelta(),
                "table " + table + ": a failed getFunction did not throw");
        assertJcoError("JCoRepository.getFunction", error, failure);
    }

    private static void assertJcoError(String site, BolRuntimeException error, JCoException expectedCause) {
        assertTrue(error.getCause() instanceof JCoException, site + " cause is not a JCo error");
        if (expectedCause != null) {
            assertSame(expectedCause, error.getCause(), site + " cause is not the JCo error");
        }
        assertEquals(String.valueOf(JCoException.JCO_ERROR_SYSTEM_FAILURE), error.getGroup(), site + " error lacks group");
        assertEquals(statedKey(), error.getKey(), site + " error lacks key");
    }

    /**
     * Runs the delta load that must fail: it throws {@link OdpLoadException}, and the error the service reports is the
     * stack trace of that failure's cause. Returns that error, which {@code getError()} hands out only once.
     */
    private static String assertLoadFails(OdpReplayRig rig, String table, String after) {
        OdpLoadException thrown = assertThrows(OdpLoadException.class,
                () -> rig.service().loadBatches(OdpService.ExtractionMode.D),
                "table " + table + ": the load returns a count after " + after);
        assertNotNull(thrown.getCause(), "table " + table + ": the load failure carries no cause");
        String error = rig.service().getError().orElse(null);
        assertEquals(ExceptionUtils.getStackTrace(thrown.getCause()), error,
                "table " + table + ": the error the service reports is not the load failure's cause");
        return error;
    }

    /** The key JCo gives an error of the stated group. */
    private static String statedKey() {
        return new JCoException(JCoException.JCO_ERROR_SYSTEM_FAILURE, "x").getKey();
    }

    private static void verifyFailed(List<OdpCallRecords.Call> calls, String table) throws Exception {
        OdpCallRecords.Call failing = calls.stream()
                .filter(c -> List.of(RESET, OPEN, OdpCallRecords.FETCH).contains(c.function()))
                .filter(c -> !errorRows(c).isEmpty()).findFirst()
                .orElseThrow(() -> new AssertionError("table " + table + " has no RESET, OPEN or FETCH with an E or A row"));
        if (failing.function().equals(RESET)) {
            verifyFailedReset(failing, calls, table);
            return;
        }
        // the first OPEN or FETCH with an E or A row fails the load: its rows are the expected messages, class and number
        List<SapMessage> errors = errorRows(failing);

        OdpReplayRig rig = OdpReplayRig.of(table, new ReplayOdpDataProvider(calls).provider(),
                OdpReplayRig.recordedPackageSize(calls));
        rig.service().resetDelta();
        String error = assertLoadFails(rig, table, "an ET_RETURN error");

        assertTrue(rig.template().sent.isEmpty(), "table " + table + ": the load produced records");
        assertNotNull(error, "table " + table + ": the load reports no error");
        for (SapMessage m : errors) {
            assertTrue(error.contains(m.message()), "table " + table + " ET_RETURN field MESSAGE missing from the error");
        }
        SapMessage first = errors.get(0);
        assertTrue(error.contains("group " + first.id()), "table " + table + " ET_RETURN field ID missing from the error");
        assertTrue(error.contains("key " + first.number()), "table " + table + " ET_RETURN field NUMBER missing from the error");
    }

    /** A RESET whose {@code ET_RETURN} has an E or A row fails the reset with that call's messages, class and number. */
    private static void verifyFailedReset(OdpCallRecords.Call reset, List<OdpCallRecords.Call> calls, String table) throws Exception {
        OdpReplayRig rig = OdpReplayRig.of(table, new ReplayOdpDataProvider(calls).provider(),
                OdpReplayRig.recordedPackageSize(calls));
        BolRuntimeException error = assertThrows(BolRuntimeException.class, () -> rig.service().resetDelta(),
                "table " + table + ": a RESET with an ET_RETURN error did not throw");
        String message = error.getMessage();
        List<SapMessage> errors = errorRows(reset);
        for (SapMessage m : errors) {
            assertTrue(message.contains(m.message()), "table " + table + " RESET ET_RETURN field MESSAGE missing from the error");
        }
        SapMessage first = errors.get(0);
        assertEquals(first.id(), error.getGroup(), "table " + table + " RESET ET_RETURN field ID is not the error's group");
        assertEquals(first.number(), error.getKey(), "table " + table + " RESET ET_RETURN field NUMBER is not the error's key");
    }
}
