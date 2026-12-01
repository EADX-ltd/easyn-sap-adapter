package com.eadx.bol.odptokafka.app.replay;

import com.eadx.bol.odptokafka.adapter.odp.OdpDataProvider;
import com.eadx.bol.odptokafka.adapter.service.base.AbstractOdpService;
import com.eadx.bol.odptokafka.adapter.service.base.OdpService;
import com.eadx.bol.odptokafka.adapter.service.base.TableLockedException;
import com.eadx.bol.odptokafka.adapter.table.TableCatalog;
import com.eadx.bol.odptokafka.app.controller.MaintenanceController;
import com.eadx.bol.odptokafka.app.error.http.BolHttpException;
import com.eadx.bol.odptokafka.app.service.MaintenanceOdpService;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.http.HttpStatus;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.content;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

/**
 * The maintenance reset of a table resets the subscription the table's loads use, replayed against the
 * RESET of the sample recording; an unknown table is rejected before any SAP call, and so is a reset while a
 * load of the table holds the table lock on another thread. L5-02: the maintenance
 * endpoint drives the same reset through the real controller.
 */
@ExtendWith(NativeJcoLibrary.class)
class MaintenanceResetReplayTest {

    private static final String TABLE = SampleRecording.TABLE;
    private static final String RESET = "RODPS_REPL_ODP_RESET";
    private static final List<String> SUBSCRIBER = List.of("I_SUBSCRIBER_TYPE", "I_SUBSCRIBER_NAME", "I_SUBSCRIBER_PROCESS");

    private static List<OdpCallRecords.Call> resetCalls() throws Exception {
        List<OdpCallRecords.Call> calls = SampleRecording.calls().stream()
                .filter(c -> c.function().equals(RESET)).toList();
        assertEquals(1, calls.size(), "table " + TABLE + ": recorded RESET calls");
        List<String> recordedImports = new ArrayList<>();
        calls.get(0).json().get("import").get("meta").forEach(m -> recordedImports.add(m.get("name").asText()));
        assertTrue(recordedImports.containsAll(SUBSCRIBER),
                "table " + TABLE + ": the recorded RESET lacks a subscriber import, has " + recordedImports);
        return calls;
    }

    /** Runs the body with the real MaintenanceOdpService, wired by Spring over the replayed provider and sample service. */
    private static void withMaintenanceService(ReplayOdpDataProvider replay, OdpReplayRig rig,
                                               Consumer<MaintenanceOdpService> body) {
        OdpDataProvider provider = replay.provider();
        OdpService<?, ?, ?> service = (OdpService<?, ?, ?>) Proxy.newProxyInstance(
                OdpService.class.getClassLoader(), new Class<?>[]{OdpService.class}, (proxy, method, args) -> {
                    try {
                        return method.invoke(rig.service(), args);
                    } catch (InvocationTargetException e) {
                        throw e.getCause();
                    }
                });
        new ApplicationContextRunner()
                .withPropertyValues("odp.services.enabled=true")
                .withBean(OdpDataProvider.class, () -> provider)
                .withBean("sampleOdpService", OdpService.class, () -> service)
                .withUserConfiguration(TableCatalog.class, MaintenanceOdpService.class)
                .run(context -> {
                    assertTrue(context.getStartupFailure() == null,
                            "context of MaintenanceOdpService failed to start: " + context.getStartupFailure());
                    body.accept(context.getBean(MaintenanceOdpService.class));
                });
    }

    @Test
    @DisplayName("maintenance reset of a known table sends the table's load subscriber and process")
    void knownTableResetUsesLoadSubscriber() throws Exception {
        List<OdpCallRecords.Call> calls = resetCalls();
        ReplayOdpDataProvider replay = new ReplayOdpDataProvider(calls);
        OdpReplayRig rig = OdpReplayRig.of(TABLE, replay.provider(), OdpReplayRig.recordedPackageSize(calls));

        withMaintenanceService(replay, rig, service -> service.resetDelta(TABLE));

        assertEquals(List.of(RESET), replay.asked, "table " + TABLE + ": function modules the reset called");
        assertEquals(List.of(), replay.importMismatches.stream()
                        .filter(n -> SUBSCRIBER.stream().anyMatch(s -> n.equals(RESET + "." + s))).toList(),
                "table " + TABLE + ": subscriber imports of the reset differing from the recorded ones");
        assertEquals(List.of(), replay.importMismatches,
                "table " + TABLE + ": imports of the reset differing from the recorded ones");
        assertEquals(0, rig.template().sent.size(), "table " + TABLE + ": records produced by a reset");
    }

    @Test
    @DisplayName("maintenance reset of an unknown table is rejected and sends no RESET")
    void unknownTableIsRejected() throws Exception {
        List<OdpCallRecords.Call> calls = resetCalls();
        ReplayOdpDataProvider replay = new ReplayOdpDataProvider(calls);
        OdpReplayRig rig = OdpReplayRig.of(TABLE, replay.provider(), OdpReplayRig.recordedPackageSize(calls));

        withMaintenanceService(replay, rig, service -> {
            BolHttpException e = assertThrows(BolHttpException.class, () -> service.resetDelta("NO_SUCH_TABLE"));
            assertEquals(HttpStatus.BAD_REQUEST, e.getHttpStatus(), "table NO_SUCH_TABLE: status of the rejection");
        });

        assertEquals(List.of(), replay.asked, "table NO_SUCH_TABLE: function modules called");
    }

    @Test
    @DisplayName("maintenance reset while a load holds the table lock is refused and sends no RESET")
    void resetWhileALoadHoldsTheLockIsRefused() throws Exception {
        List<OdpCallRecords.Call> calls = resetCalls();
        ReplayOdpDataProvider replay = new ReplayOdpDataProvider(calls);
        OdpReplayRig rig = OdpReplayRig.of(TABLE, replay.provider(), OdpReplayRig.recordedPackageSize(calls));
        @SuppressWarnings("unchecked") // reason: the rig holds the sample service with its type arguments erased
        AbstractOdpService<Object, Object, Object> table = (AbstractOdpService<Object, Object, Object>) rig.service();
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        table.addLoadWrapper(load -> {
            entered.countDown();
            try {
                release.await();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            return 0L;
        });
        ExecutorService threads = Executors.newSingleThreadExecutor();
        try {
            Future<Long> loadHoldingTheLock = threads.submit(() -> table.loadBatches(OdpService.ExtractionMode.D));
            assertTrue(entered.await(5, TimeUnit.SECONDS), "table " + TABLE + ": the blocking load wrapper never ran");

            withMaintenanceService(replay, rig, service -> assertThrows(TableLockedException.class,
                    () -> service.resetDelta(TABLE),
                    "table " + TABLE + ": maintenance reset while a load holds the table lock"));

            release.countDown();
            loadHoldingTheLock.get(5, TimeUnit.SECONDS);
        } finally {
            release.countDown();
            threads.shutdownNow();
        }
        assertEquals(List.of(), replay.asked,
                "table " + TABLE + ": function modules the maintenance reset called while a load held the table lock");
    }

    @Test
    @DisplayName("L5-02 the maintenance reset endpoint resets the named table's subscription over the replayed RESET")
    void endpointResetsTheNamedTablesSubscription() throws Exception {
        List<OdpCallRecords.Call> calls = resetCalls();
        ReplayOdpDataProvider replay = new ReplayOdpDataProvider(calls);
        OdpReplayRig rig = OdpReplayRig.of(TABLE, replay.provider(), OdpReplayRig.recordedPackageSize(calls));

        withMaintenanceService(replay, rig, service -> {
            MockMvc mvc = MockMvcBuilders.standaloneSetup(
                    new MaintenanceController(null, null, service)).build();
            try {
                mvc.perform(post("/api/odp/maintenance/views/{name}/reset", TABLE))
                        .andExpect(status().isOk())
                        .andExpect(content().string(""));
            } catch (Exception e) {
                throw new AssertionError("table " + TABLE + ": POST of the maintenance reset failed", e);
            }
        });

        assertEquals(List.of(RESET), replay.asked, "table " + TABLE + ": function modules the endpoint's reset called");
        assertEquals(0, rig.template().sent.size(), "table " + TABLE + ": records produced by the endpoint's reset");
    }
}
