package com.eadx.bol.odptokafka.common.util;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import java.net.SocketException;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.regex.Pattern;
import java.util.stream.Stream;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.slf4j.LoggerFactory;

/**
 * Tests the ids of {@code IdGenerator}: unique and increasing, the node-id range and its fallback, the layout of time,
 * node id and sequence, and how a clock that steps back is bridged or rejected. Plain unit calls, with a stepping clock
 * and the hardware-address lookup supplied by the test.
 */
class IdGeneratorTest {

    private static final int COUNT = 10_000;

    /** The custom epoch of the documented id layout: 41 bits of milliseconds since this instant. */
    private static final Instant EPOCH_2015 = Instant.parse("2015-01-01T00:00:00Z");

    private static final Instant START = Instant.parse("2026-01-01T00:00:00Z");

    @Test
    @DisplayName("L1-05 ids are unique and strictly increasing within one generator")
    void idsAreUniqueAndStrictlyIncreasing() {
        IdGenerator generator = new IdGenerator(1);
        Set<Long> seen = new HashSet<>();
        long previous = Long.MIN_VALUE;

        for (int i = 0; i < COUNT; i++) {
            long id = generator.generate();
            final int index = i;
            assertTrue(id > previous, () -> "id at index " + index + " is not greater than the id before it");
            seen.add(id);
            previous = id;
        }

        assertEquals(COUNT, seen.size(), "number of distinct ids");
    }

    @Test
    @DisplayName("a node id outside 0..1023 is rejected")
    void nodeIdOutsideRangeIsRejected() {
        IllegalArgumentException belowRange = assertThrows(IllegalArgumentException.class, () -> new IdGenerator(-1));
        assertEquals("NodeId must be between 0 and 1023", belowRange.getMessage());

        IllegalArgumentException aboveRange = assertThrows(IllegalArgumentException.class, () -> new IdGenerator(1024));
        assertEquals("NodeId must be between 0 and 1023", aboveRange.getMessage());
    }

    @Test
    @DisplayName("node ids 0 and 1023 are accepted and carried in the id")
    void nodeIdsAtTheBoundsAreAcceptedAndCarriedInTheId() {
        assertEquals(0L, nodeBits(new IdGenerator(0).generate()), "node bits for node id 0");
        assertEquals(1023L, nodeBits(new IdGenerator(1023).generate()), "node bits for node id 1023");
    }

    @Test
    @DisplayName("an id carries the clock's milliseconds since 2015, the node id and the sequence")
    void idCarriesClockMillisNodeIdAndSequence() {
        StepClock clock = new StepClock(START);
        IdGenerator generator = new IdGenerator(7, clock);
        long ms = millisSince2015(START);

        long first = generator.generate();
        long second = generator.generate();

        assertEquals((ms << 22) | (7L << 12), first, "first id in the millisecond");
        assertEquals(((ms << 22) | (7L << 12)) + 1, second, "second id in the same millisecond");
    }

    @Test
    @DisplayName("the sequence restarts at zero on the next millisecond")
    void sequenceRestartsAtZeroOnTheNextMillisecond() {
        StepClock clock = new StepClock(START);
        IdGenerator generator = new IdGenerator(7, clock);
        long ms = millisSince2015(START);
        generator.generate();
        generator.generate();

        clock.stepBy(Duration.ofMillis(1));
        long next = generator.generate();

        assertEquals(0L, next & 4095, "sequence bits on the next millisecond");
        assertEquals(ms + 1, next >> 22, "timestamp bits on the next millisecond");
    }

    @Test
    @DisplayName("when interfaces cannot be read the node id is the fallback value masked to 10 bits")
    void fallbackValueIsMaskedToTenBits() {
        int nodeId = IdGenerator.createNodeId(() -> {
            throw new SocketException("no interfaces");
        }, () -> 5000);

        assertEquals(904, nodeId);
    }

    @Test
    @DisplayName("a negative fallback value still yields a node id in range")
    void negativeFallbackValueYieldsNodeIdInRange() {
        int nodeId = IdGenerator.createNodeId(() -> {
            throw new SocketException("no interfaces");
        }, () -> -1);

        assertEquals(1023, nodeId);
    }

    @Test
    @DisplayName("a failing node-id lookup logs one WARN with the reason and the fallback id")
    void failingNodeIdLookupLogsOneWarnWithReasonAndFallbackId() {
        ListAppender<ILoggingEvent> appender = new ListAppender<>();
        appender.start();
        Logger logger = (Logger) LoggerFactory.getLogger(IdGenerator.class);
        logger.addAppender(appender);
        int nodeId;
        try {
            nodeId = IdGenerator.createNodeId(() -> {
                throw new SocketException("no interfaces");
            }, () -> 7);
        } finally {
            logger.detachAppender(appender);
            appender.stop();
        }

        List<ILoggingEvent> warnings = appender.list.stream()
                .filter(event -> event.getLevel() == Level.WARN)
                .toList();
        assertEquals(1, warnings.size(), "exactly one WARN event is logged");
        String message = warnings.get(0).getFormattedMessage();
        assertTrue(message.contains("no interfaces"), "the WARN names the reason: " + message);
        assertTrue(Pattern.compile("\\bfallback node id 7\\b").matcher(message).find(),
                "the WARN names the fallback node id 7 as its own token: " + message);
        assertEquals(7, nodeId);
    }

    @Test
    @DisplayName("no hardware addresses yield node id 0")
    void noHardwareAddressesYieldNodeIdZero() {
        int nodeId = IdGenerator.createNodeId(Stream::empty, () -> {
            throw new AssertionError("the fallback must not be called when the interfaces can be read");
        });

        assertEquals(0, nodeId);
    }

    @Test
    @DisplayName("after the clock steps back 1 s the next ids are unique and greater than the last")
    void idsStayUniqueAndIncreasingAfterAOneSecondStepBack() {
        StepClock clock = new StepClock(START);
        IdGenerator generator = new IdGenerator(7, clock);
        long ms = millisSince2015(START);
        Set<Long> seen = new HashSet<>();
        long previous = Long.MIN_VALUE;

        for (int i = 0; i < 6; i++) {
            if (i == 3) {
                clock.stepBy(Duration.ofMillis(-1000));
            }
            long id = generator.generate();
            final int index = i;
            final long before = previous;
            assertTrue(id > before, () -> "id at index " + index + " is not greater than the id before it");
            seen.add(id);
            previous = id;
        }
        assertEquals(6, seen.size(), "number of distinct ids");

        clock.set(START.plusMillis(1));
        long next = generator.generate();

        assertTrue(next > previous, "the id after the clock passes the original millisecond is greater than the last");
        assertEquals(ms + 1, next >> 22, "timestamp bits once the clock passes the original millisecond");
    }

    @Test
    @DisplayName("a step back of exactly 5000 ms is bridged")
    void stepBackOfExactlyTheBoundIsBridged() {
        StepClock clock = new StepClock(START);
        IdGenerator generator = new IdGenerator(7, clock);
        long first = generator.generate();

        clock.stepBy(Duration.ofMillis(-5000));
        long next = generator.generate();

        assertTrue(next > first, "the id after a 5000 ms step back is greater than the one before");
    }

    @Test
    @DisplayName("a step back beyond 5000 ms fails naming the regression")
    void stepBackBeyondTheBoundFailsNamingTheRegression() {
        StepClock clock = new StepClock(START);
        IdGenerator generator = new IdGenerator(7, clock);
        generator.generate();

        clock.stepBy(Duration.ofMillis(-5001));
        IllegalStateException thrown = assertThrows(IllegalStateException.class, generator::generate);

        assertTrue(thrown.getMessage().contains("moved backwards by 5001 ms"),
                () -> "message names the regression: " + thrown.getMessage());
    }

    private static long nodeBits(long id) {
        return (id >> 12) & 1023;
    }

    private static long millisSince2015(Instant instant) {
        return instant.toEpochMilli() - EPOCH_2015.toEpochMilli();
    }

    /** A clock that stands still until the test sets or steps it. */
    static final class StepClock extends Clock {

        private Instant now;

        StepClock(Instant start) {
            this.now = start;
        }

        void set(Instant instant) {
            this.now = instant;
        }

        void stepBy(Duration step) {
            this.now = now.plus(step);
        }

        @Override
        public Instant instant() {
            return now;
        }

        @Override
        public ZoneId getZone() {
            return ZoneOffset.UTC;
        }

        @Override
        public Clock withZone(ZoneId zone) {
            return this;
        }
    }
}
