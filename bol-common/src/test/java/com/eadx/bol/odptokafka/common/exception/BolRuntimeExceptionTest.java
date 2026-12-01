package com.eadx.bol.odptokafka.common.exception;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

/**
 * Tests that {@code BolRuntimeException.sapError} keeps the message, group, key and cause of an SAP error and yields a
 * {@code BolUpstreamErrorException}, and that a {@code BolRuntimeConditionException} is a {@code BolRuntimeException}.
 * Plain unit calls.
 */
class BolRuntimeExceptionTest {

    @Test
    @DisplayName("L3-08 an SAP error keeps message, group, key and cause")
    void sapErrorKeepsMessageGroupKeyAndCause() {
        IllegalStateException cause = new IllegalStateException();

        BolRuntimeException error = BolRuntimeException.sapError("stated message", "G1", "K1", cause);

        assertAll(
                () -> assertEquals("G1", error.getGroup(), "group"),
                () -> assertEquals("K1", error.getKey(), "key"),
                () -> assertSame(cause, error.getCause(), "cause"),
                () -> assertEquals("SAP error group G1 key K1: stated message", error.getMessage(), "message"));
    }

    @Test
    @DisplayName("sapError is an upstream error")
    void sapErrorIsAnUpstreamError() {
        BolRuntimeException error = BolRuntimeException.sapError("stated message", "G1", "K1", null);

        assertInstanceOf(BolUpstreamErrorException.class, error);
        assertEquals("SAP error group G1 key K1: stated message", error.getMessage());
    }

    @Test
    @DisplayName("L3-08 a condition refusal is a BolRuntimeException")
    void conditionRefusalIsABolRuntimeException() {
        IllegalStateException cause = new IllegalStateException();

        BolRuntimeConditionException withCause = new BolRuntimeConditionException("refused", cause);
        BolRuntimeConditionException withMessage = BolRuntimeConditionException.withMessage("refused");

        assertAll(
                () -> assertInstanceOf(BolRuntimeException.class, withCause, "with cause: type"),
                () -> assertInstanceOf(BolRuntimeException.class, withMessage, "withMessage: type"),
                () -> assertEquals("refused", withCause.getMessage(), "with cause: message"),
                () -> assertSame(cause, withCause.getCause(), "with cause: cause"),
                () -> assertEquals("refused", withMessage.getMessage(), "withMessage: message"),
                () -> assertNull(withMessage.getCause(), "withMessage: cause"));
    }
}
