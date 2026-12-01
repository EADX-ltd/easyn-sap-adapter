package com.eadx.bol.odptokafka.adapter.util;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.slf4j.LoggerFactory;

import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * The timing wrapper {@link Measuring#runMeasuring(Runnable, String)}: the action runs once and one debug line of the
 * form {@code Operation <name> took <n> ms} is written, read from a logback appender on the logger of
 * {@link Measuring}.
 */
class MeasuringTest {

    @Test
    @DisplayName("L1-04 runMeasuring runs the action and logs the duration")
    void runMeasuringRunsAndLogs() {
        AtomicInteger runs = new AtomicInteger();
        Logger logger = (Logger) LoggerFactory.getLogger(Measuring.class);
        ListAppender<ILoggingEvent> appender = new ListAppender<>();
        appender.start();
        Level previous = logger.getLevel();
        logger.setLevel(Level.DEBUG);
        logger.addAppender(appender);
        try {
            Measuring.runMeasuring(runs::incrementAndGet, "op-r");
        } finally {
            logger.detachAppender(appender);
            appender.stop();
            logger.setLevel(previous);
        }

        assertEquals(1, runs.get());
        List<String> timingLines = appender.list.stream()
                .filter(event -> event.getLevel() == Level.DEBUG)
                .map(ILoggingEvent::getFormattedMessage)
                .filter(message -> message.matches("Operation op-r took \\d+ ms"))
                .toList();
        assertEquals(1, timingLines.size(), "one timing line for op-r");
    }
}
