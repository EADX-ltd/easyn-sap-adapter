package com.eadx.bol.odptokafka.common.util;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.classic.spi.IThrowableProxy;
import ch.qos.logback.core.read.ListAppender;
import com.eadx.bol.odptokafka.common.exception.BolRuntimeException;
import java.io.IOException;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.slf4j.LoggerFactory;

/**
 * Tests the {@code Execution} wrappers: {@code runCatching} and {@code callCatching} swallow a failure and log it
 * under the caller's logger, {@code callThrowing} rethrows a checked exception as {@code BolRuntimeException}
 * and lets runtime exceptions and errors through unchanged. Plain unit calls, log lines read through a
 * Logback list appender.
 */
class ExecutionWrappersTest {

    private static final String OPERATION = "stated operation of T023T";
    private static final String CALLER_LOGGER_NAME = "wrappers.caller";
    private static final org.slf4j.Logger CALLER = LoggerFactory.getLogger(CALLER_LOGGER_NAME);

    @Test
    @DisplayName("L1-04 runCatching runs the action and swallows its exception")
    void runCatchingRunsAndSwallows() {
        AtomicInteger runs = new AtomicInteger();
        Execution.runCatching(CALLER, OPERATION, runs::incrementAndGet);
        assertEquals(1, runs.get());

        assertDoesNotThrow(() -> Execution.runCatching(CALLER, OPERATION, () -> {
            throw new IOException("disk");
        }));
    }

    @Test
    @DisplayName("L1-04 callCatching returns the value or the fallback")
    void callCatchingReturnsValueOrFallback() {
        assertEquals(5, Execution.callCatching(CALLER, OPERATION, () -> 5, () -> -1));
        assertEquals(-1, Execution.<Integer>callCatching(CALLER, OPERATION, () -> {
            throw new IOException("disk");
        }, () -> -1));
    }

    @Test
    @DisplayName("runCatching logs the failure with its operation label and the exception as throwable")
    void runCatchingLogsLabelAndThrowable() {
        List<ILoggingEvent> errors = errorEventsOf(() -> Execution.runCatching(CALLER, OPERATION, () -> {
            throw statedFailure();
        }));

        assertStatedFailureEvent(errors);
        assertTrue(errors.get(0).getFormattedMessage().contains(OPERATION),
                "the logged message names the operation: " + errors.get(0).getFormattedMessage());
    }

    @Test
    @DisplayName("callCatching returns the fallback and logs the exception with its cause and operation label")
    void callCatchingLogsLabelAndThrowable() {
        AtomicInteger result = new AtomicInteger();
        List<ILoggingEvent> errors = errorEventsOf(() -> result.set(Execution.<Integer>callCatching(CALLER, OPERATION, () -> {
            throw statedFailure();
        }, () -> -1)));

        assertEquals(-1, result.get());
        assertStatedFailureEvent(errors);
        assertTrue(errors.get(0).getFormattedMessage().contains(OPERATION),
                "the logged message names the operation: " + errors.get(0).getFormattedMessage());
    }

    @Test
    @DisplayName("runCatching logs the failure under the caller's logger")
    void runCatchingLogsUnderTheCallersLogger() {
        List<ILoggingEvent> events = allEventsOf(() -> Execution.runCatching(LoggerFactory.getLogger(CALLER_LOGGER_NAME),
                OPERATION, () -> {
                    throw statedFailure();
                }));

        assertEquals(1, events.size(), "exactly one event is logged for the failure");
        ILoggingEvent event = events.get(0);
        assertEquals(CALLER_LOGGER_NAME, event.getLoggerName(), "the event is logged under the caller's logger");
        assertEquals(Level.ERROR, event.getLevel(), "the event of the caller's logger is at ERROR");
        assertNotNull(event.getThrowableProxy(), "the event of the caller's logger carries the throwable");
    }

    @Test
    @DisplayName("callThrowing passes a failure on without logging it")
    void callThrowingPassesFailureOnWithoutLogging() {
        IllegalStateException runtimeFailure = new IllegalStateException("transient");
        List<ILoggingEvent> fromRuntime = allEventsOf(() -> assertSame(runtimeFailure,
                assertThrows(IllegalStateException.class, () -> Execution.<Integer>callThrowing(() -> {
                    throw runtimeFailure;
                }))));
        assertEquals(0, fromRuntime.size(), "a rethrown runtime exception is not logged");

        IOException checkedFailure = new IOException("disk");
        List<ILoggingEvent> fromChecked = allEventsOf(() -> assertSame(checkedFailure,
                assertThrows(BolRuntimeException.class, () -> Execution.<Integer>callThrowing(() -> {
                    throw checkedFailure;
                })).getCause()));
        assertEquals(0, fromChecked.size(), "a wrapped checked exception is not logged");
    }

    private static IllegalStateException statedFailure() {
        return new IllegalStateException("stated outer", new IOException("stated inner"));
    }

    private static void assertStatedFailureEvent(List<ILoggingEvent> errors) {
        assertEquals(1, errors.size(), "exactly one ERROR event is logged");
        IThrowableProxy throwable = errors.get(0).getThrowableProxy();
        assertNotNull(throwable, "logged event has no throwable");
        assertEquals("java.lang.IllegalStateException", throwable.getClassName());
        assertNotNull(throwable.getCause(), "logged throwable has no cause");
        assertEquals("java.io.IOException", throwable.getCause().getClassName());
    }

    private static List<ILoggingEvent> errorEventsOf(Runnable action) {
        return allEventsOf(action).stream()
                .filter(event -> event.getLevel() == Level.ERROR && CALLER_LOGGER_NAME.equals(event.getLoggerName()))
                .toList();
    }

    private static List<ILoggingEvent> allEventsOf(Runnable action) {
        ListAppender<ILoggingEvent> appender = new ListAppender<>();
        appender.start();
        Logger root = (Logger) LoggerFactory.getLogger(org.slf4j.Logger.ROOT_LOGGER_NAME);
        root.addAppender(appender);
        try {
            action.run();
        } finally {
            root.detachAppender(appender);
            appender.stop();
        }
        return List.copyOf(appender.list);
    }

    @Test
    @DisplayName("L1-04 callThrowing returns the value or rethrows as BolRuntimeException")
    void callThrowingReturnsOrRethrows() {
        assertEquals(5, Execution.callThrowing(() -> 5));

        BolRuntimeException thrown = assertThrows(BolRuntimeException.class,
                () -> Execution.<Integer>callThrowing(() -> {
                    throw new IOException("disk");
                }));
        assertEquals("IOException: disk", thrown.getMessage());
    }

    @Test
    @DisplayName("L1-04 callThrowing passes a runtime exception through as the same instance")
    void runtimeExceptionPassesThrough() {
        IllegalStateException failure = new IllegalStateException("transient");

        assertSame(failure, assertThrows(IllegalStateException.class,
                () -> Execution.<Integer>callThrowing(() -> {
                    throw failure;
                })));
    }

    @Test
    @DisplayName("L1-04 callThrowing wraps a checked exception with it as the cause")
    void checkedExceptionWrappedWithCause() {
        IOException failure = new IOException("disk");

        BolRuntimeException fromCallThrowing = assertThrows(BolRuntimeException.class,
                () -> Execution.<Integer>callThrowing(() -> {
                    throw failure;
                }));
        assertSame(failure, fromCallThrowing.getCause());
        assertEquals("IOException: disk", fromCallThrowing.getMessage());
    }

    @Test
    @DisplayName("L1-04 callThrowing lets an Error through unchanged")
    void errorPropagatesUnchanged() {
        Error halt = new Error("halt");

        assertSame(halt, assertThrows(Error.class,
                () -> Execution.<Integer>callThrowing(() -> {
                    throw halt;
                })));
    }
}
