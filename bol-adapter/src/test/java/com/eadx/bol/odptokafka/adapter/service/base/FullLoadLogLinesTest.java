package com.eadx.bol.odptokafka.adapter.service.base;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import com.eadx.bol.odptokafka.adapter.service.base.OdpService.ExtractionMode;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * A load through {@link TableLoadGate#load} writes one INFO line naming the table and load id before the load body
 * runs and one after it ends, under the gate's logger category.
 */
class FullLoadLogLinesTest {

    private static final String TABLE = "TABLE_A";
    private static final long LOAD_ID = 42L;

    private final Logger gateLogger = (Logger) LoggerFactory.getLogger(TableLoadGate.class);
    private final ListAppender<ILoggingEvent> appender = new ListAppender<>();

    @BeforeEach
    void attachAppender() {
        appender.start();
        gateLogger.addAppender(appender);
    }

    @AfterEach
    void detachAppender() {
        gateLogger.detachAppender(appender);
        appender.stop();
    }

    @Test
    @DisplayName("a full load logs table and load id at start and end")
    void fullLoadLogsTableAndLoadIdAtStartAndEnd() {
        TableLoadGate<String, Object, Object> gate = new TableLoadGate<>();
        AtomicInteger linesWhileLoading = new AtomicInteger(-1);

        gate.load(ExtractionMode.F, LOAD_ID, TABLE, mode -> {
            linesWhileLoading.set(linesNamingTableAndLoadId().size());
            return 7L;
        }, Duration.ofSeconds(1));

        assertEquals(2, linesNamingTableAndLoadId().size(),
                "TableLoadGate logger: INFO events naming table and load id after the load");
        assertEquals(1, linesWhileLoading.get(),
                "TableLoadGate logger: INFO events naming table and load id while the load body runs");
    }

    private List<ILoggingEvent> linesNamingTableAndLoadId() {
        return appender.list.stream()
                .filter(event -> event.getLevel() == Level.INFO)
                .filter(event -> event.getFormattedMessage().contains(TABLE)
                        && event.getFormattedMessage().contains(String.valueOf(LOAD_ID)))
                .toList();
    }
}
