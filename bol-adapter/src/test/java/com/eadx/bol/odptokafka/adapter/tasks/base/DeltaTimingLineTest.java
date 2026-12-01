package com.eadx.bol.odptokafka.adapter.tasks.base;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import com.eadx.bol.odptokafka.adapter.service.base.FakeOdpService;
import com.eadx.bol.odptokafka.adapter.service.base.OdpService;
import com.eadx.bol.odptokafka.adapter.util.Measuring;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.slf4j.LoggerFactory;

import java.util.List;
import java.util.OptionalLong;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * The timing line a delta load writes through {@link BaseSchedulerTask#executeDeltaLoad()}: it names the table and the
 * number of rows the load sent. The OdpService is a {@link FakeOdpService}; the line is read from a logback appender
 * on the logger of {@link Measuring}, which writes the timing lines at DEBUG.
 */
class DeltaTimingLineTest {

    private static final String TABLE = "TABA";

    @Test
    @DisplayName("a delta load's timing line names the table and its row count")
    void deltaTimingLineCarriesRowCount() {
        OdpService<String, Object, Object> service = FakeOdpService.<String, Object, Object>named(TABLE)
                .withTryLoadResult(OptionalLong.of(7L));
        BaseSchedulerTask<String, Object, Object> task =
                new BaseSchedulerTask<String, Object, Object>(service, true, List.of("")) { };

        Logger logger = (Logger) LoggerFactory.getLogger(Measuring.class);
        Level previousLevel = logger.getLevel();
        logger.setLevel(Level.DEBUG);
        ListAppender<ILoggingEvent> appender = new ListAppender<>();
        appender.start();
        logger.addAppender(appender);
        try {
            task.executeDeltaLoad();
        } finally {
            logger.detachAppender(appender);
            appender.stop();
            logger.setLevel(previousLevel);
        }

        List<ILoggingEvent> timingLines = appender.list.stream()
                .filter(event -> event.getLevel() == Level.DEBUG)
                .filter(event -> event.getFormattedMessage().contains("Delta load for: " + TABLE)
                        && event.getFormattedMessage().contains("7 rows"))
                .toList();
        assertEquals(1, timingLines.size(), "timing line of the TABA delta load carries its row count");
    }
}
