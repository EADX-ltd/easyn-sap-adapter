package com.eadx.bol.odptokafka.app;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZonedDateTime;

/**
 * The one settable clock of the bol-app tests: a {@link Clock} in a fixed zone whose instant the test sets or moves
 * forward while the code under test reads it. {@link #withZone(ZoneId)} returns a new clock at the current instant
 * that shares nothing with this one.
 */
public final class MutableClock extends Clock {

    private volatile Instant instant;
    private final ZoneId zone;

    public MutableClock(Instant start, ZoneId zone) {
        this.instant = start;
        this.zone = zone;
    }

    public void set(Instant at) {
        this.instant = at;
    }

    public void set(ZonedDateTime at) {
        this.instant = at.toInstant();
    }

    public void advance(Duration duration) {
        this.instant = instant.plus(duration);
    }

    @Override
    public Instant instant() {
        return instant;
    }

    @Override
    public ZoneId getZone() {
        return zone;
    }

    @Override
    public Clock withZone(ZoneId newZone) {
        return new MutableClock(instant, newZone);
    }
}
