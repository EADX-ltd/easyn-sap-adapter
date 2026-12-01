package com.eadx.bol.odptokafka.adapter.tasks.time;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.time.Clock;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * {@link TimeUtils#calculateSlot(Clock)} answers the half-hour slot of the day, hour * 2 + minute / 30, in the clock's
 * own zone; the clocks are fixed.
 */
class TimeUtilsTest {

    @ParameterizedTest(name = "{0} UTC is slot {1}")
    @CsvSource({
            "00:00, 0",
            "00:29, 0",
            "00:30, 1",
            "10:29, 20",
            "13:45, 27",
            "23:59, 47"
    })
    @DisplayName("the slot is hour * 2 + minute / 30")
    void slotIsHourTimesTwoPlusHalfHours(String time, int slot) {
        Clock clock = Clock.fixed(Instant.parse("2026-01-15T" + time + ":00Z"), ZoneOffset.UTC);

        assertEquals(slot, TimeUtils.calculateSlot(clock), "slot of " + time + " UTC");
    }

    @Test
    @DisplayName("the slot is read in the clock's own zone")
    void slotIsReadInTheClocksOwnZone() {
        // 12:15 UTC in January is 13:15 in Berlin (UTC+1): slot 26, not 24
        Clock clock = Clock.fixed(Instant.parse("2026-01-15T12:15:00Z"), ZoneId.of("Europe/Berlin"));

        assertEquals(26, TimeUtils.calculateSlot(clock), "slot of 13:15 Berlin time");
    }

    @Test
    @DisplayName("the slot on the system clock lies between 0 and 47")
    void slotOnTheSystemClockIsInRange() {
        int slot = TimeUtils.calculateSlot();

        assertTrue(slot >= 0 && slot <= 47, "slot on the system clock: " + slot);
    }
}
