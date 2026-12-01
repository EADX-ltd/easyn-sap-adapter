package com.eadx.bol.odptokafka.adapter.util;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import io.lktk.NativeBLAKE3;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

/**
 * Tests that {@code KeyEncoding.encodeKey} escapes separator and escape characters and writes a null part as empty,
 * and that a failing BLAKE3 hash closes its hasher and rethrows the original error. Plain unit calls with a mocked
 * {@code NativeBLAKE3}. {@code convertToString} gives a property's string form and keeps a null property null.
 */
class KeyEncodingTest {

    @Test
    @DisplayName("L1-01 encoded key escapes the separator and the escape in each part")
    void encodedKeyEscapesSeparatorAndEscape() {
        String separatorInFirst = KeyEncoding.encodeKey("100", "A.B", "C");
        String separatorInSecond = KeyEncoding.encodeKey("100", "A", "B.C");

        assertEquals("100.A\\.B.C", separatorInFirst);
        assertEquals("100.A.B\\.C", separatorInSecond);
        assertNotEquals(separatorInFirst, separatorInSecond);

        String escapeAtEnd = KeyEncoding.encodeKey("A\\", "B");
        String escapeBeforeSeparator = KeyEncoding.encodeKey("A", "\\.B");

        assertEquals("A\\\\.B", escapeAtEnd);
        assertEquals("A.\\\\\\.B", escapeBeforeSeparator);
        assertNotEquals(escapeAtEnd, escapeBeforeSeparator);
    }

    @Test
    @DisplayName("L1-01 encoded key writes a null part as an empty one and keeps plain parts as before")
    void encodedKeyWritesNullAsEmptyAndKeepsPlainParts() {
        assertEquals("100..X", KeyEncoding.encodeKey("100", null, "X"));
        assertEquals(KeyEncoding.encodeKey("100", "", "X"), KeyEncoding.encodeKey("100", null, "X"));

        assertEquals("100.M1.B1", KeyEncoding.encodeKey("100", "M1", "B1"));
    }

    @Test
    @DisplayName("L1-01 a failing hash closes its hasher and reports the original error")
    void failingHashClosesHasherAndReportsOriginalError() throws Exception {
        NativeBLAKE3 hasher = mock(NativeBLAKE3.class);
        IllegalStateException failure = new IllegalStateException("hash output failed");
        when(hasher.getOutput()).thenThrow(failure);

        RuntimeException thrown = assertThrows(RuntimeException.class,
                () -> KeyEncoding.calculateBlake3Hash("A", () -> hasher));

        verify(hasher, times(1)).close();
        assertSame(failure, thrown, "error reaching the caller");
    }

    @Test
    @DisplayName("convertToString gives the string form of a property and null for a null property")
    void convertToStringKeepsNullAbsent() {
        assertEquals("42", KeyEncoding.convertToString(42), "string form of the integer property 42");
        assertNull(KeyEncoding.convertToString(null), "string form of a null property");
    }
}
