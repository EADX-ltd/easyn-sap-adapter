package com.eadx.bol.odptokafka.app.replay;

import com.eadx.bol.odptokafka.adapter.service.base.AbstractOdpService;
import com.eadx.bol.odptokafka.adapter.service.base.OdpService;
import com.eadx.bol.odptokafka.adapter.service.base.OdpServiceTestAccess;
import com.sap.conn.jco.JCoContext;
import com.sap.conn.jco.JCoDestination;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Layer 3 pointer lifecycle (L3-17): a delta load of one served Fixture table runs on a thread other than the one that
 * began the stateful JCo context at start-up (the test thread stands in for it). After the load its request no longer
 * sits in the list of opened requests, and shutdown asks SAP for no further call: the record list of the Fixture is
 * exhausted after the load, so any call at shutdown is a second CLOSE.
 */
@ExtendWith(NativeJcoLibrary.class)
class OdpPointerLifecycleTest {

    private static final String TABLE = SampleRecording.TABLE;

    @Test
    @DisplayName("L3-17 a load on a thread other than the start-up thread leaves no pointer listed and shutdown closes none")
    void loadOnAnotherThreadLeavesNoPointer() throws Exception {
        JCoDestination destination = ReplayDestination.destination();
        JCoContext.begin(destination);
        ExecutorService executor = Executors.newSingleThreadExecutor();
        try {
            List<OdpCallRecords.Call> calls = SampleRecording.calls();
            ReplayOdpDataProvider provider = new ReplayOdpDataProvider(calls);
            OdpReplayRig rig = OdpReplayRig.of(TABLE, provider.provider(), OdpReplayRig.recordedPackageSize(calls));
            AbstractOdpService<?, ?, ?> service = rig.service();

            Long count = executor.submit(() -> {
                service.resetDelta();
                return service.loadBatches(OdpService.ExtractionMode.D);
            }).get();
            assertNotNull(count, "table " + TABLE + ": the load returned no count");

            assertTrue(OdpServiceTestAccess.openedConnections(service).isEmpty(), "table " + TABLE + ": a pointer is still listed after the load");

            List<String> askedBeforeShutdown = new ArrayList<>(provider.asked);
            assertDoesNotThrow(service::destroy, "table " + TABLE + ": destroy() asked SAP for a call");
            assertEquals(askedBeforeShutdown, provider.asked, "table " + TABLE + ": destroy() issued RODPS_REPL_ODP_CLOSE");
        } finally {
            executor.shutdownNow();
            while (JCoContext.isStateful(destination)) {
                JCoContext.end(destination);
            }
        }
    }
}
