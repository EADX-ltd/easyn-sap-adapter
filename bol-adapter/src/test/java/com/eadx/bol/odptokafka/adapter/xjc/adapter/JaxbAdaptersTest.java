package com.eadx.bol.odptokafka.adapter.xjc.adapter;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalTime;
import java.time.format.DateTimeParseException;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * The JAXB adapters convert SAP's fixed date and time texts: date {@code yyyyMMdd}, time
 * {@code HHmmss}, instant {@code yyyyMMddHHmmss} read as UTC. Expected values are stated here.
 * The SAP zero date is pinned as today's contract: the date and instant adapters reject it, the
 * zero time is midnight.
 */
class JaxbAdaptersTest {

    private final LocalDateAdapter dateAdapter = new LocalDateAdapter();
    private final LocalTimeAdapter timeAdapter = new LocalTimeAdapter();
    private final InstantAdapter instantAdapter = new InstantAdapter();

    @Test
    @DisplayName("L1-13 date adapter reads and writes yyyyMMdd")
    void dateBothWays() throws Exception {
        assertEquals(LocalDate.of(2024, 2, 29), dateAdapter.unmarshal("20240229"));
        assertEquals("20240229", dateAdapter.marshal(LocalDate.of(2024, 2, 29)));
        assertEquals(LocalDate.of(1999, 1, 1), dateAdapter.unmarshal("19990101"));
        assertEquals("19990101", dateAdapter.marshal(LocalDate.of(1999, 1, 1)));
    }

    @Test
    @DisplayName("L1-13 time adapter reads and writes HHmmss")
    void timeBothWays() throws Exception {
        assertEquals(LocalTime.of(23, 59, 59), timeAdapter.unmarshal("235959"));
        assertEquals("235959", timeAdapter.marshal(LocalTime.of(23, 59, 59)));
        assertEquals(LocalTime.of(7, 5, 3), timeAdapter.unmarshal("070503"));
        assertEquals("070503", timeAdapter.marshal(LocalTime.of(7, 5, 3)));
    }

    @Test
    @DisplayName("L1-13 instant adapter reads and writes yyyyMMddHHmmss in UTC")
    void instantBothWaysInUtc() throws Exception {
        assertEquals(Instant.parse("2024-02-29T23:59:59Z"), instantAdapter.unmarshal("20240229235959"));
        assertEquals("20240229235959", instantAdapter.marshal(Instant.parse("2024-02-29T23:59:59Z")));
        assertEquals("20241231233000", instantAdapter.marshal(Instant.parse("2024-12-31T23:30:00Z")));
    }

    @Test
    @DisplayName("L1-13 null and blank give null")
    void nullAndBlankGiveNull() throws Exception {
        for (String blank : new String[] {null, "", "   "}) {
            assertNull(dateAdapter.unmarshal(blank), "date adapter, input [" + blank + "]");
            assertNull(timeAdapter.unmarshal(blank), "time adapter, input [" + blank + "]");
            assertNull(instantAdapter.unmarshal(blank), "instant adapter, input [" + blank + "]");
        }
        assertNull(dateAdapter.marshal(null));
        assertNull(timeAdapter.marshal(null));
        assertNull(instantAdapter.marshal(null));
    }

    @Test
    @DisplayName("L1-13 the SAP zero date is rejected by the date and instant adapters")
    void zeroDateIsRejected() {
        assertThrows(DateTimeParseException.class, () -> dateAdapter.unmarshal("00000000"));
        assertThrows(DateTimeParseException.class, () -> instantAdapter.unmarshal("00000000000000"));
    }

    @Test
    @DisplayName("L1-13 time 000000 is midnight")
    void zeroTimeIsMidnight() throws Exception {
        assertEquals(LocalTime.MIDNIGHT, timeAdapter.unmarshal("000000"));
        assertEquals("000000", timeAdapter.marshal(LocalTime.MIDNIGHT));
    }
}
