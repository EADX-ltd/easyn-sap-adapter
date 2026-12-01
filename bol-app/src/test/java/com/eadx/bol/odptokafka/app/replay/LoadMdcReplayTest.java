package com.eadx.bol.odptokafka.app.replay;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import com.eadx.bol.odptokafka.adapter.kafka.producer.base.MdcPropagatingProducer;
import com.eadx.bol.odptokafka.adapter.service.base.OdpService;
import org.apache.kafka.clients.producer.MockProducer;
import org.apache.kafka.common.KafkaException;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.slf4j.LoggerFactory;
import org.slf4j.MDC;
import org.springframework.kafka.core.KafkaTemplate;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.LockSupport;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * A replay full load of one Fixture table through the real {@link KafkaTemplate}, whose broker is a {@link MockProducer}
 * completed by a second thread: the first send fails, so the template's failure line is written on that thread. Every
 * line of the load, that one included, carries the load's table and load id in the MDC, and the load thread's MDC is
 * empty once the load has ended.
 */
@ExtendWith(NativeJcoLibrary.class)
class LoadMdcReplayTest {

    private static final String TABLE = SampleRecording.TABLE;
    private static final long LOAD_ID = 4711L;

    @Test
    @DisplayName("every line of a full load, the failed send's callback line included, carries the table and load id")
    void everyLineOfAFullLoadCarriesTableAndLoadId() throws Exception {
        Path dir = SampleRecording.dir();
        assertTrue(Files.isDirectory(dir), "no Fixture directory " + dir);
        List<OdpCallRecords.Call> calls = OdpCallRecords.calls(dir).stream()
                .filter(c -> !c.function().equals("RODPS_REPL_ODP_RESET")).toList();
        ReplayOdpDataProvider replay = new ReplayOdpDataProvider(calls);
        replay.allowedModeOverride = "F";
        Broker broker = new Broker();
        KafkaTemplate<Object, Object> template = new KafkaTemplate<>(() -> new MdcPropagatingProducer<>(broker));
        OdpReplayRig rig = OdpReplayRig.of(TABLE, replay.provider(), OdpReplayRig.recordedPackageSize(calls), template);

        AtomicReference<Map<String, String>> loadThreadMdc = new AtomicReference<>();
        Thread load = new Thread(() -> {
            try {
                rig.service().loadBatches(OdpService.ExtractionMode.F, LOAD_ID);
            } catch (RuntimeException expected) {
                // the failed send fails the load; what is logged on the way is under test, not the outcome
            } finally {
                loadThreadMdc.set(MDC.getCopyOfContextMap());
            }
        }, "load");
        Thread callback = new Thread(() -> {
            boolean failed = false;
            while (load.isAlive()) {
                boolean completed;
                if (failed) {
                    completed = broker.completeNext();
                } else {
                    completed = broker.errorNext(new KafkaException("send refused"));
                    failed = completed;
                }
                if (!completed) {
                    LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(1));
                }
            }
        }, "callback");

        ListAppender<ILoggingEvent> appender = new ListAppender<>();
        Logger root = (Logger) LoggerFactory.getLogger(org.slf4j.Logger.ROOT_LOGGER_NAME);
        appender.start();
        root.addAppender(appender);
        try {
            load.start();
            callback.start();
            load.join(TimeUnit.SECONDS.toMillis(60));
            callback.join(TimeUnit.SECONDS.toMillis(10));
        } finally {
            root.detachAppender(appender);
        }

        assertFalse(load.isAlive(), "thread load: the full load did not end within 60 s");
        List<ILoggingEvent> events = List.copyOf(appender.list);
        assertTrue(events.stream().anyMatch(e -> "callback".equals(e.getThreadName()) && e.getLevel() == Level.ERROR),
                "thread callback: no ERROR event, the failed send's line was not logged there");
        for (ILoggingEvent e : events) {
            String where = "event of logger " + e.getLoggerName() + " on thread " + e.getThreadName() + ": MDC key ";
            assertEquals(TABLE, e.getMDCPropertyMap().get("table"), where + "table");
            assertEquals("4711", e.getMDCPropertyMap().get("loadId"), where + "loadId");
        }
        Map<String, String> after = loadThreadMdc.get();
        assertTrue(after == null || after.isEmpty(), "thread load: MDC keys left after the load " + (after == null ? "" : after.keySet()));
    }

    /** The mocked broker: sends wait for the callback thread; closing is a no-op, as the template closes after each send. */
    private static final class Broker extends MockProducer<Object, Object> {

        Broker() {
            super(false, (topic, data) -> new byte[0], (topic, data) -> new byte[0]);
        }

        @Override
        public void close() {
            // kept open across sends
        }

        @Override
        public void close(Duration timeout) {
            // kept open across sends
        }
    }
}
