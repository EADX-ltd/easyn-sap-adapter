package com.eadx.bol.odptokafka.app.replay;

import com.eadx.bol.odptokafka.adapter.service.base.AbstractOdpService;
import com.eadx.bol.odptokafka.adapter.service.base.OdpService;
import com.sap.conn.jco.JCoContext;
import com.sap.conn.jco.JCoDestination;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Layer 3 load context (L3-18): every call of a delta load of one served Fixture table runs in a stateful JCo context
 * begun on the load's own thread and ended when the load ends. A thread that already holds a begun context (as the
 * start-up thread did when the provider began one at start-up) keeps it begun after a load: JCo counts nested
 * contexts, so the load's {@code end} matches only its own {@code begin}.
 */
@ExtendWith(NativeJcoLibrary.class)
class OdpLoadContextTest {

    private static final String TABLE = SampleRecording.TABLE;

    /** One RFC as the replay hook saw it: its name, whether its thread was stateful, and that thread. */
    private record SeenCall(String function, boolean stateful, Thread thread) {
    }

    @Test
    @DisplayName("L3-18 a load runs every call in a stateful context begun and ended on its own thread")
    void loadRunsInItsOwnContext() throws Exception {
        JCoDestination destination = ReplayDestination.destination();
        ExecutorService executor = Executors.newSingleThreadExecutor();
        try {
            List<SeenCall> seen = new ArrayList<>();
            AbstractOdpService<?, ?, ?> service = serviceRecording(seen);
            Thread loadThread = executor.submit(Thread::currentThread).get();

            Long count = executor.submit(() -> load(service, seen)).get();
            assertNotNull(count, "table " + TABLE + ": the load returned no count");

            List<String> functions = seen.stream().map(SeenCall::function).toList();
            assertTrue(functions.contains("RODPS_REPL_ODP_OPEN"), "table " + TABLE + ": the load made no OPEN call");
            assertTrue(functions.contains("RODPS_REPL_ODP_CLOSE"), "table " + TABLE + ": the load made no CLOSE call");
            for (SeenCall call : seen) {
                assertTrue(call.stateful(), "table " + TABLE + ": " + call.function() + " ran outside a stateful context");
                assertSame(loadThread, call.thread(), "table " + TABLE + ": " + call.function() + " ran on another thread");
            }

            assertFalse(executor.submit(() -> JCoContext.isStateful(destination)).get(),
                    "table " + TABLE + ": the load left its context begun");
            assertFalse(JCoContext.isStateful(destination), "table " + TABLE + ": the test thread holds a context");
        } finally {
            executor.shutdownNow();
        }
    }

    @Test
    @DisplayName("L3-18 a load on a thread that holds a begun context leaves that context begun")
    void loadKeepsTheContextItsThreadHeld() throws Exception {
        JCoDestination destination = ReplayDestination.destination();
        JCoContext.begin(destination);
        try {
            List<SeenCall> seen = new ArrayList<>();
            AbstractOdpService<?, ?, ?> service = serviceRecording(seen);

            Long count = load(service, seen);
            assertNotNull(count, "table " + TABLE + ": the load returned no count");

            assertTrue(JCoContext.isStateful(destination), "table " + TABLE + ": the load ended the context its thread held");
        } finally {
            while (JCoContext.isStateful(destination)) {
                JCoContext.end(destination);
            }
        }
    }

    private static AbstractOdpService<?, ?, ?> serviceRecording(List<SeenCall> seen) throws Exception {
        List<OdpCallRecords.Call> calls = SampleRecording.calls();
        ReplayOdpDataProvider provider = new ReplayOdpDataProvider(calls);
        JCoDestination destination = ReplayDestination.destination();
        provider.afterFill = f -> seen.add(
                new SeenCall(f.getName(), JCoContext.isStateful(destination), Thread.currentThread()));
        return OdpReplayRig.of(TABLE, provider.provider(), OdpReplayRig.recordedPackageSize(calls)).service();
    }

    /** Resets the delta as {@code OdpLoadRetryTest} does, then loads; only the load's own calls stay in {@code seen}. */
    private static Long load(AbstractOdpService<?, ?, ?> service, List<SeenCall> seen) {
        service.resetDelta();
        seen.clear();
        return service.loadBatches(OdpService.ExtractionMode.D);
    }
}
