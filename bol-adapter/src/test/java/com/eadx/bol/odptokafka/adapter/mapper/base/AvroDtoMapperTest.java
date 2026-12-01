package com.eadx.bol.odptokafka.adapter.mapper.base;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.ByteBuffer;
import java.time.LocalDateTime;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * Tests the conversions of {@code AvroDtoMapper}: date-times to UTC, nulls to null, a byte buffer to its remaining
 * bytes without moving it, and an {@code Integer} to a {@code Short} only inside the short range. Plain unit calls on
 * an identity mapper.
 */
class AvroDtoMapperTest {

    private final AvroDtoMapper<Object, Object> mapper = new IdentityAvroDtoMapper<>();

    @Test
    @DisplayName("a LocalDateTime maps to the same wall-clock time at offset UTC")
    void localDateTimeMapsToSameWallTimeAtUtc() {
        assertEquals(OffsetDateTime.of(2026, 11, 20, 13, 45, 30, 123_000_000, ZoneOffset.UTC),
                mapper.map(LocalDateTime.of(2026, 11, 20, 13, 45, 30, 123_000_000)),
                "OffsetDateTime mapped from LocalDateTime");
    }

    @Test
    @DisplayName("null maps to null in every conversion")
    void nullsMapToNull() {
        assertNull(mapper.map((LocalDateTime) null), "null LocalDateTime");
        assertNull(mapper.map((OffsetDateTime) null), "null OffsetDateTime");
        assertNull(mapper.map((ByteBuffer) null), "null ByteBuffer");
        assertNull(mapper.map((byte[]) null), "null byte[]");
        assertNull(mapper.map((Integer) null), "null Integer");
        assertNull(mapper.map((Short) null), "null Short");
    }

    @ParameterizedTest(name = "{0} maps to its remaining bytes")
    @MethodSource("buffers")
    void bufferMapsToItsRemainingBytes(String kind, ByteBuffer buffer, byte[] expected) {
        int position = buffer.position();
        assertArrayEquals(expected, mapper.map(buffer), "bytes mapped from " + kind);
        assertEquals(position, buffer.position(), "position of the source buffer, " + kind);
    }

    static Stream<Arguments> buffers() {
        return Stream.of(
                Arguments.of("a whole heap buffer",
                        ByteBuffer.wrap(new byte[]{1, 2, 3, 4, 5}), new byte[]{1, 2, 3, 4, 5}),
                Arguments.of("a buffer with position 2",
                        ByteBuffer.wrap(new byte[]{1, 2, 3, 4, 5}).position(2), new byte[]{3, 4, 5}),
                Arguments.of("a buffer with limit 3 below capacity 5",
                        ByteBuffer.wrap(new byte[]{1, 2, 3, 4, 5}, 0, 3), new byte[]{1, 2, 3}),
                Arguments.of("a read-only buffer",
                        ByteBuffer.wrap(new byte[]{1, 2, 3}).asReadOnlyBuffer(), new byte[]{1, 2, 3}),
                Arguments.of("a direct buffer",
                        ByteBuffer.allocateDirect(3).put(new byte[]{7, 8, 9}).flip(), new byte[]{7, 8, 9}));
    }

    @ParameterizedTest(name = "the Integer {0} outside the short range fails instead of truncating")
    @ValueSource(ints = {32768, -32769, Integer.MAX_VALUE})
    void integerOutsideShortRangeFails(int value) {
        assertThrows(ArithmeticException.class, () -> mapper.map(Integer.valueOf(value)),
                "Integer outside the short range");
    }

    @ParameterizedTest(name = "the Integer {0} inside the short range maps to the same short")
    @ValueSource(ints = {32767, -32768, 0})
    void integerInsideShortRangeMapsExactly(int value) {
        assertEquals(Short.valueOf((short) value), mapper.map(Integer.valueOf(value)),
                "Short mapped from Integer");
    }
}
