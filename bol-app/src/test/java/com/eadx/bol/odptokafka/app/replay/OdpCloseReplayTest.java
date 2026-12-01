package com.eadx.bol.odptokafka.app.replay;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.classic.spi.IThrowableProxy;
import ch.qos.logback.core.read.ListAppender;
import com.eadx.bol.odptokafka.adapter.service.base.OdpService;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.sap.conn.jco.JCoException;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.slf4j.LoggerFactory;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * A JCo failure of {@code RODPS_REPL_ODP_CLOSE} is logged once, with the {@link JCoException} as its cause,
 * and does not change the load's result.
 */
@ExtendWith(NativeJcoLibrary.class)
class OdpCloseReplayTest {

    private static final String CLOSE = "RODPS_REPL_ODP_CLOSE";
    private static final String FAILURE = "replayed failure of " + CLOSE;

    @Test
    @DisplayName("a JCoException on CLOSE is logged once with its cause")
    void closeFailureIsLoggedOnceWithItsCause() throws Exception {
        String table = SampleRecording.TABLE;
        List<OdpCallRecords.Call> all = SampleRecording.calls();
        OdpCallRecords.Call close = all.stream().filter(c -> c.function().equals(CLOSE)).findFirst()
                .orElseThrow(() -> new AssertionError("table " + table + " has no " + CLOSE + " record"));
        ((ObjectNode) close.json()).put("error", "stated failure");

        OdpReplayRig rig = OdpReplayRig.of(table, new ReplayOdpDataProvider(all).provider(),
                OdpReplayRig.recordedPackageSize(all));

        Logger extractorLogger = (Logger) LoggerFactory.getLogger(
"com.eadx.bol.odptokafka.adapter.service.base.OdpExtractor");
        ListAppender<ILoggingEvent> appender = new ListAppender<>();
        appender.start();
        extractorLogger.addAppender(appender);
        Long returned;
        try {
            rig.service().resetDelta();
            returned = rig.service().loadBatches(OdpService.ExtractionMode.D);
        } finally {
            extractorLogger.detachAppender(appender);
            appender.stop();
        }

        List<ILoggingEvent> closeErrors = appender.list.stream()
                .filter(e -> e.getLevel() == Level.ERROR)
                .filter(OdpCloseReplayTest::carriesCloseFailure)
                .toList();
        assertEquals(1, closeErrors.size(),
                "table " + table + " CLOSE: ERROR events carrying the CLOSE failure");
        IThrowableProxy cause = closeErrors.get(0).getThrowableProxy();
        assertNotNull(cause, "table " + table + " CLOSE: the ERROR event has no cause attached");
        assertEquals(JCoException.class.getName(), cause.getClassName(),
                "table " + table + " CLOSE: class of the attached cause");
        assertTrue(cause.getMessage().contains(FAILURE),
                "table " + table + " CLOSE: the attached cause is not the replayed CLOSE failure");

        assertTrue(rig.service().getError().isEmpty(), "table " + table + ": a failing CLOSE fails the load");
        assertEquals(Long.valueOf(OdpCallRecords.rows(all).size()), returned,
                "table " + table + ": count returned by loadBatches vs rows in the FETCH pages");
    }

    /** The event names the CLOSE failure in its message or in its attached throwable. */
    private static boolean carriesCloseFailure(ILoggingEvent e) {
        if (e.getFormattedMessage() != null && e.getFormattedMessage().contains(FAILURE)) {
            return true;
        }
        IThrowableProxy t = e.getThrowableProxy();
        return t != null && t.getMessage() != null && t.getMessage().contains(FAILURE);
    }
}
