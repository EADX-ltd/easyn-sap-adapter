package com.eadx.bol.odptokafka.common.retry.aspect;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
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
import com.eadx.bol.odptokafka.common.retry.pregenerated.NoopRecoveryCallback;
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
 * The default recovery of {@code @BolRetry} logs the failure it recovers from: a {@code @BolRetry} method without
 * listeners, woven by {@link BolRetryConfiguration}, the {@link NoopRecoveryCallback} logger captured with a Logback
 * {@link ListAppender}. Nothing is mocked.
 */
@SpringJUnitConfig(BolRetryAspectRecoveryLogTest.Config.class)
class BolRetryAspectRecoveryLogTest {

    private final Logger recoveryLogger = (Logger) LoggerFactory.getLogger(NoopRecoveryCallback.class);
    private final ListAppender<ILoggingEvent> appender = new ListAppender<>();
    private Level previousLevel;

    @Autowired
    RecoveryProbe probe;

    @BeforeEach
    void attachAppender() {
        previousLevel = recoveryLogger.getLevel();
        recoveryLogger.setLevel(Level.DEBUG);
        appender.start();
        recoveryLogger.addAppender(appender);
    }

    @AfterEach
    void detachAppender() {
        recoveryLogger.detachAppender(appender);
        appender.stop();
        recoveryLogger.setLevel(previousLevel);
    }

    @Test
    @DisplayName("L1-07 an exhausted call with the default recovery logs one WARN naming the operation, the attempts and"
            + " the exception")
    void defaultRecoveryLogsOneWarn() {
        assertNull(probe.connect(), "the default recovery returns null");

        List<ILoggingEvent> warnings = appender.list.stream()
                .filter(event -> event.getLevel() == Level.WARN)
                .toList();
        assertEquals(1, warnings.size(), "NoopRecoveryCallback: WARN event count");
        ILoggingEvent warning = warnings.get(0);
        assertAll(
                () -> assertTrue(warning.getFormattedMessage().contains("RecoveryProbe.connect"),
                        "NoopRecoveryCallback: WARN names the operation"),
                () -> assertTrue(warning.getFormattedMessage().contains("after 3 attempts"),
                        "NoopRecoveryCallback: WARN names the attempt count"),
                () -> assertNotNull(warning.getThrowableProxy(), "NoopRecoveryCallback: WARN carries an exception"),
                () -> assertEquals(IllegalStateException.class.getName(),
                        warning.getThrowableProxy() == null ? null : warning.getThrowableProxy().getClassName(),
                        "NoopRecoveryCallback: WARN carries the last exception"));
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
        RecoveryProbe recoveryProbe() {
            return new RecoveryProbe();
        }
    }

    static class RecoveryProbe {

        @BolRetry(retryPolicy = ThreeAttempts.class, backOffPolicy = NoWait.class)
        public String connect() {
            throw new IllegalStateException("transient");
        }
    }
}
