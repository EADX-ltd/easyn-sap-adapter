package com.eadx.bol.odptokafka.app.replay;

import com.eadx.bol.odptokafka.adapter.odp.OdpDataProvider;
import com.eadx.bol.odptokafka.adapter.service.base.OdpService;
import com.sap.conn.jco.JCoRepository;
import org.apache.commons.lang3.exception.ExceptionUtils;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * A load against a SAP repository that has no {@code RODPS_REPL_ODP_OPEN} fails with an exception naming the function
 * module and the table, never with a bare {@link NullPointerException}.
 * <p>
 * The load runs through the real service of the Fixture table; SAP is a Mockito provider whose destination is
 * the Replay destination and whose repository is left unstubbed, so every function module lookup answers none.
 */
@ExtendWith(NativeJcoLibrary.class)
class MissingFunctionModuleTest {

    private static final String TABLE = SampleRecording.TABLE;
    private static final String OPEN = "RODPS_REPL_ODP_OPEN";

    @Test
    @DisplayName("a full load without RODPS_REPL_ODP_OPEN in the repository fails naming the module and the table")
    void fullLoadWithoutOpenModuleFailsNamingModuleAndTable() throws Exception {
        OdpDataProvider provider = mock(OdpDataProvider.class);
        when(provider.getDestination()).thenReturn(ReplayDestination.destination());
        when(provider.getJCoRepository()).thenReturn(mock(JCoRepository.class));
        OdpReplayRig rig = OdpReplayRig.of(TABLE, provider,
                OdpReplayRig.recordedPackageSize(OdpCallRecords.calls(tableDir())),
                OdpReplayRig.Ports.NONE);

        RuntimeException thrown = assertThrows(RuntimeException.class,
                () -> rig.service().loadBatches(OdpService.ExtractionMode.F));

        List<Throwable> chain = ExceptionUtils.getThrowableList(thrown);
        String messages = chain.stream().map(String::valueOf).collect(Collectors.joining(" | "));
        assertFalse(chain.stream().anyMatch(NullPointerException.class::isInstance),
                "table " + TABLE + ": the load failed with a NullPointerException: " + messages);
        assertTrue(messages.contains(OPEN), "table " + TABLE + ": the failure does not name " + OPEN + ": " + messages);
        assertTrue(messages.contains(TABLE), "table " + TABLE + ": the failure does not name the table: " + messages);
        assertTrue(messages.contains("SAP function module " + OPEN + " not found (table " + TABLE + ")"),
                "table " + TABLE + ": the failure does not carry the missing-module message: " + messages);
    }

    private static Path tableDir() {
        Path dir = SampleRecording.dir();
        assertTrue(Files.isDirectory(dir), "no Fixture directory " + dir);
        return dir;
    }
}
