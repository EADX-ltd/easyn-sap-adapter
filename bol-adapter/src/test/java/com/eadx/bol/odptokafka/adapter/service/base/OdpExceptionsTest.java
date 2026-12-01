package com.eadx.bol.odptokafka.adapter.service.base;

import com.eadx.bol.odptokafka.common.exception.BolRuntimeException;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;

/**
 * The messages and causes of the load service's exceptions: a failed load names its table and keeps the cause, a
 * locked table names the table and the retry, a missing record names its key.
 */
class OdpExceptionsTest {

    @Test
    @DisplayName("OdpLoadException names the table and keeps the cause")
    void odpLoadExceptionNamesTheTable() {
        IllegalStateException cause = new IllegalStateException("broken");

        OdpLoadException error = new OdpLoadException("T001", cause);

        assertEquals("load of T001 failed", error.getMessage(), "message of OdpLoadException");
        assertSame(cause, error.getCause(), "cause of OdpLoadException");
    }

    @Test
    @DisplayName("TableLockedException names the table and the retry")
    void tableLockedExceptionNamesTheTable() {
        TableLockedException error = new TableLockedException("T001");

        assertEquals("a running load holds the table lock of T001; retry when the load has finished",
                error.getMessage(), "message of TableLockedException");
        assertNull(error.getCause(), "cause of TableLockedException");
    }

    @Test
    @DisplayName("RecordNotFoundException names the key and is a BolRuntimeException")
    void recordNotFoundExceptionNamesTheKey() {
        RecordNotFoundException error = new RecordNotFoundException(42);

        assertEquals("Entry with key : 42 was not found", error.getMessage(), "message of RecordNotFoundException");
        assertNull(error.getCause(), "cause of RecordNotFoundException");
        assertInstanceOf(BolRuntimeException.class, error, "type of RecordNotFoundException");
    }
}
