package com.eadx.bol.odptokafka.adapter.tasks.slot;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZonedDateTime;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.SoftAssertions.assertSoftly;

/**
 * A slot task that throws does not stop the other tasks of its slot, and a one-time task is removed after the run of
 * its slot whether it threw or not. The scheduler and its tasks run for real; the clock is the only boundary replaced.
 * Slot = hour * 2 + minute / 30, so 10:15 is slot 20.
 */
class SlotTaskFailureTest {

    private static final ZoneId BERLIN = ZoneId.of("Europe/Berlin");
    /** Wednesday 2026-11-18 10:15 Europe/Berlin: slot 20. */
    private static final ZonedDateTime WEDNESDAY_10_15 = ZonedDateTime.of(2026, 11, 18, 10, 15, 0, 0, BERLIN);

    private final List<String> runs = new CopyOnWriteArrayList<>();

    /** A one-time task of slot 20 that records its name and then runs {@code after}. */
    private SlotTask oneTimeTask(String name, Runnable after) {
        return SlotTask.builder()
                .slotNumber(20)
                .taskList(TaskList.EVERYDAY)
                .oneTime(true)
                .command(deleteBefore -> {
                    runs.add(name);
                    after.run();
                })
                .build()
                .withDeleteBefore(0L);
    }

    @Test
    @DisplayName("L5-07 a one-time task that throws does not stop the next one-time task of its slot, and both are "
            + "removed after the run")
    void throwingOneTimeTaskDoesNotStopTheNextAndBothAreRemoved() {
        MovableClock clock = new MovableClock(WEDNESDAY_10_15.toInstant());
        SlotScheduledTask scheduler = new SlotScheduledTask(true, clock);
        scheduler.registerOneTimeTask(oneTimeTask("first", () -> {
            throw new IllegalStateException("first one-time task fails");
        }));
        scheduler.registerOneTimeTask(oneTimeTask("second", () -> { }));

        assertSoftly(softly -> {
            scheduler.execute();
            softly.assertThat(runs).as("one-time tasks run in slot 20").containsExactly("first", "second");

            clock.advance(Duration.ofDays(1));
            scheduler.execute();
            softly.assertThat(runs).as("one-time tasks of slot 20 the next day, after removal")
                    .containsExactly("first", "second");
        });
    }

    @Test
    @DisplayName("L5-07 a regular task that throws does not stop the next regular task of its slot")
    void throwingRegularTaskDoesNotStopTheNext() {
        SlotScheduledTask scheduler = new SlotScheduledTask(true, Clock.fixed(WEDNESDAY_10_15.toInstant(), BERLIN));
        scheduler.registerTask(regularTask("first", () -> {
            throw new IllegalStateException("first regular task fails");
        }));
        scheduler.registerTask(regularTask("second", () -> { }));

        scheduler.execute();

        assertThat(runs).as("regular tasks run in slot 20 on Wednesday").containsExactly("first", "second");
    }

    /** A regular task of slot 20, every day, that records its name and then runs {@code after}. */
    private SlotTask regularTask(String name, Runnable after) {
        return SlotTask.builder()
                .slotNumber(20)
                .taskList(TaskList.EVERYDAY)
                .oneTime(false)
                .command(deleteBefore -> {
                    runs.add(name);
                    after.run();
                })
                .build();
    }

    /** A clock fixed in Europe/Berlin that the test moves forward by hand. */
    private static final class MovableClock extends Clock {

        private Instant now;

        MovableClock(Instant now) {
            this.now = now;
        }

        void advance(Duration duration) {
            now = now.plus(duration);
        }

        @Override
        public ZoneId getZone() {
            return BERLIN;
        }

        @Override
        public Clock withZone(ZoneId zone) {
            return Clock.fixed(now, zone);
        }

        @Override
        public Instant instant() {
            return now;
        }
    }
}
