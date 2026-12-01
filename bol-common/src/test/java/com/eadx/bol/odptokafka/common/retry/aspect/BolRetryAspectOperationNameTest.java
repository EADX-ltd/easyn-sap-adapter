package com.eadx.bol.odptokafka.common.retry.aspect;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import com.eadx.bol.odptokafka.common.configuration.BolRetryConfiguration;
import com.eadx.bol.odptokafka.common.retry.annotation.BolRetry;
import com.eadx.bol.odptokafka.common.retry.aspect.BolRetryAspectTest.NoWait;
import com.eadx.bol.odptokafka.common.retry.aspect.BolRetryAspectTest.ThreeAttempts;
import com.eadx.bol.odptokafka.common.retry.pregenerated.LoggingRetryListener;
import java.util.List;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.EnableAspectJAutoProxy;
import org.springframework.context.annotation.Import;
import org.springframework.test.context.junit.jupiter.SpringJUnitConfig;

/**
 * The retry aspect names the operation it retries, so the lines of {@link LoggingRetryListener} name it: a
 * {@code @BolRetry} method woven by {@link BolRetryConfiguration}, the listener's logger captured with a Logback
 * {@link ListAppender}. Nothing is mocked.
 */
@SpringJUnitConfig(BolRetryAspectOperationNameTest.Config.class)
class BolRetryAspectOperationNameTest {

    private static final String OPERATION = "Probe.connect";

    private final Logger listenerLogger = (Logger) LoggerFactory.getLogger(LoggingRetryListener.class);
    private final ListAppender<ILoggingEvent> appender = new ListAppender<>();
    private Level previousLevel;

    @Autowired
    Probe probe;

    @Autowired
    ChildProbe childProbe;

    @BeforeEach
    void attachAppender() {
        previousLevel = listenerLogger.getLevel();
        listenerLogger.setLevel(Level.DEBUG);
        appender.start();
        listenerLogger.addAppender(appender);
    }

    @AfterEach
    void detachAppender() {
        listenerLogger.detachAppender(appender);
        appender.stop();
        listenerLogger.setLevel(previousLevel);
    }

    @Test
    @DisplayName("an exhausted @BolRetry call logs one ERROR naming the advised class and method")
    void exhaustedRetryNamesTheAdvisedMethod() {
        assertNull(probe.connect());

        List<ILoggingEvent> errors = appender.list.stream()
                .filter(event -> event.getLevel() == Level.ERROR)
                .toList();
        assertEquals(1, errors.size(), "LoggingRetryListener: ERROR event count");
        assertTrue(errors.get(0).getFormattedMessage().contains(OPERATION),
                "LoggingRetryListener: ERROR message names the operation");
        assertFalse(appender.list.stream().anyMatch(event -> event.getFormattedMessage().contains("unnamed operation")),
                "LoggingRetryListener: no event of any level says unnamed operation");
    }

    @Test
    @DisplayName("an exhausted @BolRetry call inherited from a superclass names the target class")
    void inheritedRetryNamesTheTargetClass() {
        assertNull(childProbe.connect());

        List<ILoggingEvent> errors = appender.list.stream()
                .filter(event -> event.getLevel() == Level.ERROR)
                .toList();
        assertEquals(1, errors.size(), "LoggingRetryListener: ERROR event count");
        assertTrue(errors.get(0).getFormattedMessage().contains("ChildProbe.connect"),
                "LoggingRetryListener: ERROR message names the target class");
    }

    @Configuration
    @Import(BolRetryConfiguration.class)
    @EnableAspectJAutoProxy(proxyTargetClass = true)
    static class Config {

        @Bean
        ThreeAttempts threeAttempts() {
            return new ThreeAttempts();
        }

        @Bean
        NoWait noWait() {
            return new NoWait();
        }

        @Bean
        Probe probe() {
            return new Probe();
        }

        @Bean
        ChildProbe childProbe() {
            return new ChildProbe();
        }
    }

    static class Probe {

        @BolRetry(retryPolicy = ThreeAttempts.class, backOffPolicy = NoWait.class,
                retryListeners = LoggingRetryListener.class)
        public String connect() {
            throw new IllegalStateException("transient");
        }
    }

    static class BaseProbe {

        @BolRetry(retryPolicy = ThreeAttempts.class, backOffPolicy = NoWait.class,
                retryListeners = LoggingRetryListener.class)
        public String connect() {
            throw new IllegalStateException("transient");
        }
    }

    /** Inherits the annotated {@link BaseProbe#connect()} without overriding it. */
    static class ChildProbe extends BaseProbe {
    }
}
