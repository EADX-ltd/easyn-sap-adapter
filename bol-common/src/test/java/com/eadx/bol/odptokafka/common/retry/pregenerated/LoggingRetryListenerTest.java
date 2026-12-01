package com.eadx.bol.odptokafka.common.retry.pregenerated;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.classic.spi.IThrowableProxy;
import ch.qos.logback.core.read.ListAppender;
import java.util.List;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.slf4j.LoggerFactory;
import org.springframework.retry.RetryCallback;
import org.springframework.retry.RetryContext;
import org.springframework.retry.RetryListener;
import org.springframework.retry.backoff.NoBackOffPolicy;
import org.springframework.retry.policy.SimpleRetryPolicy;
import org.springframework.retry.support.RetryTemplate;

/**
 * Levels and operation name of {@link LoggingRetryListener}: a real {@link RetryTemplate} with three attempts and no
 * back-off; a first listener names the operation in {@link RetryContext#NAME} on open (spring-retry 2.0 does not copy
 * the callback label there); the listener's logger is captured with a Logback {@link ListAppender}.
 */
class LoggingRetryListenerTest {

    private static final String OPERATION = "sap connect";
    private static final int MAX_ATTEMPTS = 3;
    private static final String FAILURE_MESSAGE = "attempt failed";

    private final Logger listenerLogger = (Logger) LoggerFactory.getLogger(LoggingRetryListener.class);
    private final ListAppender<ILoggingEvent> appender = new ListAppender<>();
    private Level previousLevel;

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
    @DisplayName("An exhausted retry logs one ERROR naming the operation and each failed attempt at WARN")
    void exhaustedRetryLogsOneErrorNamingTheOperation() {
        RetryTemplate template = template();

        assertThrows(IllegalStateException.class, () -> template.execute(new RetryCallback<Object, RuntimeException>() {
            @Override
            public Object doWithRetry(RetryContext context) {
                throw new IllegalStateException(FAILURE_MESSAGE);
            }
        }));

        List<ILoggingEvent> errors = eventsAt(Level.ERROR);
        assertEquals(1, errors.size(), "LoggingRetryListener: number of ERROR events after exhausted retries");
        assertTrue(errors.get(0).getFormattedMessage().contains(OPERATION),
                "LoggingRetryListener: ERROR event message names the operation");
        assertEquals(MAX_ATTEMPTS, eventsAt(Level.WARN).size(),
                "LoggingRetryListener: number of WARN events, one per failed attempt");
        assertEquals(0, eventsAt(Level.INFO).size(), "LoggingRetryListener: number of INFO events");
    }

    @Test
    @DisplayName("Each failed attempt's WARN carries the thrown exception as its cause")
    void eachFailedAttemptWarnCarriesTheCause() {
        RetryTemplate template = template();

        assertThrows(IllegalStateException.class, () -> template.execute(new RetryCallback<Object, RuntimeException>() {
            @Override
            public Object doWithRetry(RetryContext context) {
                throw new IllegalStateException(FAILURE_MESSAGE);
            }
        }));

        List<ILoggingEvent> warnings = eventsAt(Level.WARN);
        assertEquals(MAX_ATTEMPTS, warnings.size(),
                "LoggingRetryListener: number of WARN events, one per failed attempt");
        for (int i = 0; i < warnings.size(); i++) {
            IThrowableProxy cause = warnings.get(i).getThrowableProxy();
            assertNotNull(cause, "LoggingRetryListener: WARN event " + (i + 1) + " carries a throwable");
            assertEquals(IllegalStateException.class.getName(), cause.getClassName(),
                    "LoggingRetryListener: WARN event " + (i + 1) + " cause class");
            assertEquals(FAILURE_MESSAGE, cause.getMessage(),
                    "LoggingRetryListener: WARN event " + (i + 1) + " cause message");
        }
    }

    @Test
    @DisplayName("A successful operation logs only at DEBUG")
    void successLogsOnlyAtDebug() throws Exception {
        RetryTemplate template = template();

        template.execute(new RetryCallback<String, RuntimeException>() {
            @Override
            public String doWithRetry(RetryContext context) {
                return "done";
            }
        });

        long atInfoOrAbove = appender.list.stream().filter(e -> e.getLevel().isGreaterOrEqual(Level.INFO)).count();
        assertEquals(0, atInfoOrAbove, "LoggingRetryListener: number of events at INFO or above after success");
        assertFalse(eventsAt(Level.DEBUG).isEmpty(), "LoggingRetryListener: at least one DEBUG event after success");
    }

    private RetryTemplate template() {
        RetryTemplate template = new RetryTemplate();
        template.setRetryPolicy(new SimpleRetryPolicy(MAX_ATTEMPTS));
        template.setBackOffPolicy(new NoBackOffPolicy());
        template.setListeners(new RetryListener[] {new NamingListener(), new LoggingRetryListener()});
        return template;
    }

    private List<ILoggingEvent> eventsAt(Level level) {
        return appender.list.stream().filter(e -> e.getLevel() == level).toList();
    }

    private static final class NamingListener implements RetryListener {
        @Override
        public <T, E extends Throwable> boolean open(RetryContext context, RetryCallback<T, E> callback) {
            context.setAttribute(RetryContext.NAME, OPERATION);
            return true;
        }
    }
}
