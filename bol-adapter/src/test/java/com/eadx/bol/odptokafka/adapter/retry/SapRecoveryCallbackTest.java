package com.eadx.bol.odptokafka.adapter.retry;

import com.eadx.bol.odptokafka.common.exception.BolUpstreamUnavailableException;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.retry.context.RetryContextSupport;

import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Once the SAP connection retry gives up, {@link SapRecoveryCallback} rethrows: the failure carries the last error as
 * its cause and names the number of attempts and that error's message, or says that no error was recorded. Spring
 * Retry's own {@link RetryContextSupport} stands in for the retry template's context.
 */
class SapRecoveryCallbackTest {

    private final SapRecoveryCallback callback = new SapRecoveryCallback();

    @Test
    @DisplayName("recover rethrows the last error as the cause, naming the attempt count and the error's message")
    void recoverRethrowsLastError() {
        RetryContextSupport context = new RetryContextSupport(null);
        IllegalStateException last = new IllegalStateException("connection refused");
        context.registerThrowable(new IllegalStateException("first attempt failed"));
        context.registerThrowable(last);

        BolUpstreamUnavailableException thrown = assertThrows(BolUpstreamUnavailableException.class,
                () -> callback.recover(context));

        assertSame(last, thrown.getCause(), "cause of the rethrown failure");
        assertTrue(thrown.getMessage().contains("2 attempts"), "message names the two attempts: " + thrown.getMessage());
        assertTrue(thrown.getMessage().contains("connection refused"), "message names the last error: " + thrown.getMessage());
    }

    @Test
    @DisplayName("recover with no recorded error says so and carries no cause")
    void recoverWithoutRecordedError() {
        RetryContextSupport context = new RetryContextSupport(null);

        BolUpstreamUnavailableException thrown = assertThrows(BolUpstreamUnavailableException.class,
                () -> callback.recover(context));

        assertNull(thrown.getCause(), "cause of the rethrown failure");
        assertTrue(thrown.getMessage().contains("no error recorded"), "message without a recorded error: " + thrown.getMessage());
    }
}
