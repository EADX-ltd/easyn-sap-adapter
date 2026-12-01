package com.eadx.bol.odptokafka.app.replay;

import com.eadx.bol.odptokafka.adapter.service.base.OdpLoadException;
import com.eadx.bol.odptokafka.adapter.service.base.OdpService;
import com.eadx.bol.odptokafka.adapter.GlobalMeterRegistry;
import com.sap.conn.jco.JCoTable;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.Timer;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.api.extension.RegisterExtension;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.UnaryOperator;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * On the Replay, every load records the {@code bol.load.*} meters per table and mode in Micrometer's global
 * registry. SAP is replaced by the recorded Fixture calls, Kafka by the collecting template;
 * {@link GlobalMeterRegistry} joins a fresh registry to the global registry for each test. The full load is the sample
 * recording's FETCH page; the failing load is the {@code ET_RETURN} injection of {@code OdpReplayErrorTest} ("L3-08 an
 * ET_RETURN error after served pages fails the load") on the sample's FETCH split into two pages; the empty load is the
 * delta of the sample with its FETCH emptied (SAP served no row).
 */
@ExtendWith(NativeJcoLibrary.class)
class LoadMetersReplayTest {

    private static final String TABLE = SampleRecording.TABLE;
    private static final String CLOSE = "RODPS_REPL_ODP_CLOSE";

    @RegisterExtension
    final GlobalMeterRegistry meters = new GlobalMeterRegistry();

    @Test
    @DisplayName("a replayed full load of the sample table records rows, a success sample, the last success and no load in progress")
    void fullLoadRecordsRowsSuccessAndLastSuccess() throws Exception {
        long expectedRows = OdpCallRecords.rows(SampleRecording.calls()).size();
        OdpReplayRig rig = fullLoadRig(TABLE, UnaryOperator.identity());

        long before = Instant.now().getEpochSecond();
        rig.service().loadBatches(OdpService.ExtractionMode.F);
        long after = Instant.now().getEpochSecond();

        Counter rows = meters.registry().find("bol.load.rows").tags("table", TABLE, "mode", "FULL").counter();
        assertNotNull(rows, "bol.load.rows table=" + TABLE + " mode=FULL: meter expected");
        assertEquals((double) expectedRows, rows.count(), "bol.load.rows table=" + TABLE + " mode=FULL vs rows of the recorded FETCH page");
        Timer success = meters.registry().find("bol.load.duration").tags("table", TABLE, "mode", "FULL", "outcome", "success").timer();
        assertNotNull(success, "bol.load.duration table=" + TABLE + " mode=FULL outcome=success: meter expected");
        assertEquals(1L, success.count(), "bol.load.duration outcome=success samples");
        double lastSuccess = gauge("bol.load.last.success", TABLE, "FULL").value();
        assertTrue(lastSuccess >= before && lastSuccess <= after,
                "bol.load.last.success " + lastSuccess + " outside [" + before + ", " + after + "]");
        assertEquals(0.0, gauge("bol.load.in.progress", TABLE, "FULL").value(), "bol.load.in.progress after the load");
    }

    @Test
    @DisplayName("a load failing on an ET_RETURN error counts one failure and keeps the last success")
    void failedLoadCountsFailureAndKeepsLastSuccess() throws Exception {
        String table = TABLE;
        List<OdpCallRecords.Call> all = EtReturnRows.withTwoFetchPages(SampleRecording.calls());

        // a successful delta first, so the last success the failure must keep is set
        OdpReplayRig ok = OdpReplayRig.of(table, new ReplayOdpDataProvider(all).provider(), OdpReplayRig.recordedPackageSize(all));
        ok.service().resetDelta();
        long before = Instant.now().getEpochSecond();
        ok.service().loadBatches(OdpService.ExtractionMode.D);
        long after = Instant.now().getEpochSecond();
        double lastSuccessBefore = gauge("bol.load.last.success", table, "DELTA").value();
        assertTrue(lastSuccessBefore >= before && lastSuccessBefore <= after,
                "bol.load.last.success " + lastSuccessBefore + " after the successful delta of " + table
                        + " outside [" + before + ", " + after + "]");

        OdpReplayRig failing = OdpReplayRig.of(table, etReturnErrorAfterFirstDataPage(all, table).provider(),
                OdpReplayRig.recordedPackageSize(all));
        failing.service().resetDelta();
        assertThrows(OdpLoadException.class, () -> failing.service().loadBatches(OdpService.ExtractionMode.D),
                "table " + table + ": the load with an ET_RETURN error returns a count");

        assertEquals(1.0, failures(table), "bol.load.failures table=" + table + " mode=DELTA after one failed load");
        Timer failure = meters.registry().find("bol.load.duration").tags("table", table, "mode", "DELTA", "outcome", "failure").timer();
        assertNotNull(failure, "bol.load.duration table=" + table + " outcome=failure: meter expected");
        assertEquals(1L, failure.count(), "bol.load.duration outcome=failure samples");
        assertEquals(lastSuccessBefore, gauge("bol.load.last.success", table, "DELTA").value(),
                "bol.load.last.success after the failed load");
        assertEquals(0.0, gauge("bol.load.in.progress", table, "DELTA").value(), "bol.load.in.progress after the failed load");
    }

    /** The load is held where it hands its first batch to the producer, inside the load and after the first FETCH. */
    @Test
    @DisplayName("a load held inside the fetch reads in progress 1")
    void heldLoadReadsInProgress() throws Exception {
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        OdpReplayRig rig = fullLoadRig(TABLE, producer -> holdingFirstSendBatch(producer, entered, release));

        CompletableFuture<Long> load = CompletableFuture.supplyAsync(() -> rig.service().loadBatches(OdpService.ExtractionMode.F));
        try {
            assertTrue(entered.await(30, TimeUnit.SECONDS), "the load never reached its first sendBatch");
            assertEquals(1.0, gauge("bol.load.in.progress", TABLE, "FULL").value(), "bol.load.in.progress while the load is held");
        } finally {
            release.countDown();
        }
        load.get(30, TimeUnit.SECONDS);
        assertEquals(0.0, gauge("bol.load.in.progress", TABLE, "FULL").value(), "bol.load.in.progress after the load");
    }

    @Test
    @DisplayName("a load that sends 0 rows records an empty sample and no rows")
    void emptyLoadRecordsEmptySampleAndNoRows() throws Exception {
        String table = TABLE;
        List<OdpCallRecords.Call> calls = EtReturnRows.withEmptyFetch(SampleRecording.calls());
        assertEquals(0, OdpCallRecords.rows(calls).size(), "table " + table + ": rows in the emptied FETCH pages");
        OdpReplayRig rig = OdpReplayRig.of(table, new ReplayOdpDataProvider(calls).provider(),
                OdpReplayRig.recordedPackageSize(calls));

        rig.service().resetDelta();
        long returned = rig.service().loadBatches(OdpService.ExtractionMode.D);

        assertEquals(0L, returned, "table " + table + ": rows returned by the empty load");
        Timer empty = meters.registry().find("bol.load.duration").tags("table", table, "mode", "DELTA", "outcome", "empty").timer();
        assertNotNull(empty, "bol.load.duration table=" + table + " outcome=empty: meter expected");
        assertEquals(1L, empty.count(), "bol.load.duration outcome=empty samples");
        Counter rows = meters.registry().find("bol.load.rows").tags("table", table, "mode", "DELTA").counter();
        assertNotNull(rows, "bol.load.rows table=" + table + " after an empty load: meter expected");
        assertEquals(0.0, rows.count(), "bol.load.rows table=" + table + " after an empty load");
        // the global registry hands a fresh registry the timers an earlier test of the same table registered, at zero
        Timer success = meters.registry().find("bol.load.duration").tags("table", table, "mode", "DELTA", "outcome", "success").timer();
        assertTrue(success == null || success.count() == 0,
                "bol.load.duration table=" + table + " outcome=success samples after an empty load");
    }

    private Gauge gauge(String name, String table, String mode) {
        Gauge g = meters.registry().find(name).tags("table", table, "mode", mode).gauge();
        assertNotNull(g, name + " table=" + table + " mode=" + mode + ": meter expected");
        return g;
    }

    private double failures(String table) {
        Counter c = meters.registry().find("bol.load.failures").tags("table", table, "mode", "DELTA").counter();
        return c == null ? 0.0 : c.count();
    }

    /** A full load as the slot scheduler runs it: the recorded calls without RESET, the extraction mode stated as F. */
    private static OdpReplayRig fullLoadRig(String table, UnaryOperator<Object> wrapProducer) throws Exception {
        List<OdpCallRecords.Call> calls = OdpCallRecords.calls(SampleRecording.root().resolve(table)).stream()
                .filter(c -> !c.function().equals("RODPS_REPL_ODP_RESET")).toList();
        ReplayOdpDataProvider replay = new ReplayOdpDataProvider(calls);
        replay.allowedModeOverride = "F";
        return OdpReplayRig.of(table, replay.provider(), OdpReplayRig.recordedPackageSize(calls), wrapProducer);
    }

    /** As {@code OdpReplayErrorTest}: the FETCH after the first data page answers with an {@code ET_RETURN} E row. */
    private static ReplayOdpDataProvider etReturnErrorAfterFirstDataPage(List<OdpCallRecords.Call> all, String table) {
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
        OdpCallRecords.Call failingFetch = fetches.get(firstData + 1);
        int k = firstData + 2;
        List<OdpCallRecords.Call> calls = new ArrayList<>(all.subList(0, all.indexOf(failingFetch) + 1));
        calls.add(all.stream().filter(c -> c.function().equals(CLOSE)).findFirst()
                .orElseThrow(() -> new AssertionError("table " + table + " has no " + CLOSE + " record")));
        ReplayOdpDataProvider replay = new ReplayOdpDataProvider(calls);
        int[] fetched = {0};
        replay.afterFill = f -> {
            if (f.getName().equals(OdpCallRecords.FETCH) && ++fetched[0] == k) {
                JCoTable ret = f.getTableParameterList().getTable("ET_RETURN");
                ret.appendRow();
                ret.setValue("TYPE", "E");
                ret.setValue("ID", "ZT01");
                ret.setValue("NUMBER", "001");
                ret.setValue("MESSAGE", "stated fetch failure");
            }
        };
        return replay;
    }

    /** The producer behind a proxy whose first {@code sendBatch} signals {@code entered} and waits for {@code release}. */
    private static Object holdingFirstSendBatch(Object producer, CountDownLatch entered, CountDownLatch release) {
        Set<Class<?>> interfaces = new LinkedHashSet<>();
        for (Class<?> c = producer.getClass(); c != null; c = c.getSuperclass()) {
            Collections.addAll(interfaces, c.getInterfaces());
        }
        AtomicBoolean held = new AtomicBoolean();
        return Proxy.newProxyInstance(producer.getClass().getClassLoader(), interfaces.toArray(new Class<?>[0]),
                (px, m, a) -> {
                    if (m.getName().equals("sendBatch") && held.compareAndSet(false, true)) {
                        entered.countDown();
                        if (!release.await(30, TimeUnit.SECONDS)) {
                            throw new IllegalStateException("the held load was never released");
                        }
                    }
                    try {
                        return m.invoke(producer, a);
                    } catch (InvocationTargetException e) {
                        throw e.getCause();
                    }
                });
    }
}
