package com.eadx.bol.odptokafka.adapter.tasks.time;

import java.time.Clock;
import java.time.LocalTime;
import java.time.ZoneId;

/**
 * The time zone of the S/4 scheduling and monitoring (Europe/Berlin) and the half-hour slot of the day in it.
 */
public final class TimeUtils {

    public static final String CET_ZONE_ID = "Europe/Berlin";
    public static final ZoneId CET_ZONE = ZoneId.of(CET_ZONE_ID);

    private TimeUtils() {
    }

    /**
     * The current half-hour slot of the day on the system clock of the Europe/Berlin zone.
     *
     * @return the slot, hour * 2 + minute / 30, from 0 to 47
     */
    public static int calculateSlot() {
        return calculateSlot(Clock.system(CET_ZONE));
    }

    /**
     * The half-hour slot of the day the given clock is in, in the clock's own zone.
     *
     * @param clock read once for the local time of day
     * @return the slot, hour * 2 + minute / 30, from 0 to 47
     */
    public static int calculateSlot(Clock clock) {
        LocalTime currentTime = LocalTime.now(clock);
        return currentTime.getHour() * 2 + (currentTime.getMinute() / 30);
    }

}
