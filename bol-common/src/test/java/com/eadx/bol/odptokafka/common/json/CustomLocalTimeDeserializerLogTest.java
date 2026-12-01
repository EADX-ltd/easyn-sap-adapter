package com.eadx.bol.odptokafka.common.json;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.exc.InvalidFormatException;
import com.fasterxml.jackson.databind.module.SimpleModule;
import java.time.LocalTime;
import java.util.List;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.slf4j.LoggerFactory;

/**
 * An unparseable SAP time read through {@link CustomLocalTimeDeserializer} fails without writing the input value to
 * any log event: an {@link ObjectMapper} with the deserializer registered reads a value of no known time shape, and
 * every event at any level is captured with a Logback {@link ListAppender} on the root logger.
 */
class CustomLocalTimeDeserializerLogTest {

    private static final String UNPARSEABLE = "T52X9";

    private final Logger rootLogger = (Logger) LoggerFactory.getLogger(org.slf4j.Logger.ROOT_LOGGER_NAME);
    private final ListAppender<ILoggingEvent> appender = new ListAppender<>();
    private Level previousLevel;

    @BeforeEach
    void attachAppender() {
        previousLevel = rootLogger.getLevel();
        rootLogger.setLevel(Level.ALL);
        appender.start();
        rootLogger.addAppender(appender);
    }

    @AfterEach
    void detachAppender() {
        rootLogger.detachAppender(appender);
        appender.stop();
        rootLogger.setLevel(previousLevel);
    }

    @Test
    @DisplayName("an unparseable SAP time value is not logged")
    void unparseableValueIsNotLogged() {
        ObjectMapper mapper = new ObjectMapper()
                .registerModule(new SimpleModule().addDeserializer(LocalTime.class, new CustomLocalTimeDeserializer()));

        assertThrows(InvalidFormatException.class,
                () -> mapper.readValue("\"" + UNPARSEABLE + "\"", LocalTime.class),
                "CustomLocalTimeDeserializer: an unparseable time fails with InvalidFormatException");

        List<ILoggingEvent> events = List.copyOf(appender.list);
        for (ILoggingEvent event : events) {
            assertFalse(event.getFormattedMessage().contains(UNPARSEABLE),
                    "root logger: an event of logger " + event.getLoggerName() + " at level " + event.getLevel()
                            + " carries the input value in its message");
            assertTrue(event.getThrowableProxy() == null
                            || event.getThrowableProxy().getMessage() == null
                            || !event.getThrowableProxy().getMessage().contains(UNPARSEABLE),
                    "root logger: an event of logger " + event.getLoggerName() + " at level " + event.getLevel()
                            + " carries the input value in its throwable message");
        }
    }
}
