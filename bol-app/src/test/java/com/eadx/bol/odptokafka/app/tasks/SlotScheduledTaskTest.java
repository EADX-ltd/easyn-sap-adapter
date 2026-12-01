package com.eadx.bol.odptokafka.app.tasks;

import com.eadx.bol.odptokafka.adapter.tasks.slot.SlotScheduledTask;
import com.eadx.bol.odptokafka.adapter.tasks.slot.SlotTask;
import com.eadx.bol.odptokafka.adapter.tasks.slot.TaskList;
import com.eadx.bol.odptokafka.app.LogCapture;
import com.eadx.bol.odptokafka.app.MutableClock;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.time.Clock;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZonedDateTime;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The slot scheduler fires the tasks of the slot its clock is in; the clock is the only boundary replaced.
 * Slot = hour * 2 + minute / 30, so 10:15 is slot 20 and 10:45 slot 21.
 * <p>
 * A slot that overruns is modelled by its task's command moving a {@link MutableClock} forward. Spring's cron
 * trigger skips the firings that fell due while the method was busy, so the next firing is the first half hour
 * after the run ended: a run from 10:00 to 11:15 is followed by the firing at 11:30, not by 10:30 or 11:00.
 */
class SlotScheduledTaskTest {

    private static final ZoneId BERLIN = ZoneId.of("Europe/Berlin");
    /** Wednesday 2026-11-18 10:15 Europe/Berlin: slot 20. */
    private static final ZonedDateTime WEDNESDAY_10_15 = ZonedDateTime.of(2026, 11, 18, 10, 15, 0, 0, BERLIN);
    /** Wednesday 2026-11-18 10:00 Europe/Berlin: start of slot 20. */
    private static final ZonedDateTime WEDNESDAY_10_00 = ZonedDateTime.of(2026, 11, 18, 10, 0, 0, 0, BERLIN);
    /** Saturday 2026-11-21 10:15 Europe/Berlin: slot 20. */
    private static final ZonedDateTime SATURDAY_10_15 = ZonedDateTime.of(2026, 11, 21, 10, 15, 0, 0, BERLIN);

    private final List<String> runs = new CopyOnWriteArrayList<>();
    private final List<Long> deleteBefores = new CopyOnWriteArrayList<>();

    private static SlotScheduledTask scheduler(ZonedDateTime at, boolean enabled) {
        return new SlotScheduledTask(enabled, Clock.fixed(at.toInstant(), BERLIN));
    }

    private static SlotScheduledTask scheduler(Clock clock, boolean enabled) {
        return new SlotScheduledTask(enabled, clock);
    }

    private SlotTask task(String name, int slot, TaskList list) {
        return task(name, slot, list, () -> { });
    }

    /** A regular task that records its name and then runs {@code after}, e.g. a clock move that models an overrun. */
    private SlotTask task(String name, int slot, TaskList list, Runnable after) {
        return SlotTask.builder()
                .slotNumber(slot)
                .taskList(list)
                .oneTime(false)
                .command(deleteBefore -> {
                    runs.add(name);
                    deleteBefores.add(deleteBefore);
                    after.run();
                })
                .build();
    }

    @Test
    @DisplayName("L5-07 a task of the current slot fires and a task of the next slot does not")
    void currentSlotFiresNextSlotDoesNot() {
        SlotScheduledTask scheduler = scheduler(WEDNESDAY_10_15, true);
        scheduler.registerTask(task("slot20", 20, TaskList.EVERYDAY));
        scheduler.registerTask(task("slot21", 21, TaskList.EVERYDAY));

        scheduler.execute();

        assertThat(runs).containsExactly("slot20");
    }

    @Test
    @DisplayName("L5-07 a weekday-only task does not fire on a Saturday, an every-day task does")
    void weekdayOnlyTaskSkipsSaturday() {
        SlotScheduledTask scheduler = scheduler(SATURDAY_10_15, true);
        scheduler.registerTask(task("weekdaysOnly", 20, TaskList.WEEKDAY));
        scheduler.registerTask(task("everyDay", 20, TaskList.EVERYDAY));

        scheduler.execute();

        assertThat(runs).containsExactly("everyDay");
    }

    @Test
    @DisplayName("L5-07 a one-time task fires at its slot once and is then removed")
    void oneTimeTaskFiresOnce() {
        SlotScheduledTask scheduler = scheduler(WEDNESDAY_10_15, true);
        // The scheduler stamps delete-before on regular tasks only; a one-time task is registered with its own
        // delete-before, since SlotTask.execute() hands it to the command as a primitive long.
        SlotTask oneTime = task("oneTime", 20, TaskList.EVERYDAY).withDeleteBefore(0L);
        scheduler.registerOneTimeTask(oneTime);

        scheduler.execute();
        scheduler.execute();

        assertThat(runs).containsExactly("oneTime");
    }

    @Test
    @DisplayName("L5-07 a firing task gets the clock's instant as delete-before")
    void firingTaskGetsClockInstantAsDeleteBefore() {
        SlotScheduledTask scheduler = scheduler(WEDNESDAY_10_15, true);
        scheduler.registerTask(task("slot20", 20, TaskList.EVERYDAY));

        scheduler.execute();

        assertThat(deleteBefores).containsExactly(WEDNESDAY_10_15.toInstant().toEpochMilli());
    }

    @Test
    @DisplayName("L5-07 a firing hands delete-before to the command and leaves the registered task unchanged")
    void firingLeavesRegisteredTaskUnchanged() {
        SlotScheduledTask scheduler = scheduler(WEDNESDAY_10_15, true);
        SlotTask registered = task("slot20", 20, TaskList.EVERYDAY);
        scheduler.registerTask(registered);

        scheduler.execute();

        assertThat(deleteBefores).containsExactly(WEDNESDAY_10_15.toInstant().toEpochMilli());
        assertThat(registered.getDeleteBefore()).as("delete-before of the registered task").isNull();
    }

    @Test
    @DisplayName("L5-07 with schedulers disabled nothing fires")
    void disabledSchedulerFiresNothing() {
        SlotScheduledTask scheduler = scheduler(WEDNESDAY_10_15, false);
        scheduler.registerTask(task("slot20", 20, TaskList.EVERYDAY));
        SlotTask oneTime = task("oneTime", 20, TaskList.EVERYDAY).withDeleteBefore(0L);
        scheduler.registerOneTimeTask(oneTime);

        scheduler.execute();

        assertThat(runs).isEmpty();
    }

    @Test
    @DisplayName("L5-07 slots missed while an earlier slot overran run once each at the next firing")
    void missedSlotsRunOnceEachAtNextFiring() {
        MutableClock clock = new MutableClock(WEDNESDAY_10_00.toInstant(), BERLIN);
        SlotScheduledTask scheduler = overrunningScheduler(clock);

        scheduler.execute();
        clock.set(WEDNESDAY_10_00.withHour(11).withMinute(30));
        scheduler.execute();

        assertThat(runs).containsExactly("slot20", "slot21", "slot22", "slot23");
    }

    @Test
    @DisplayName("L5-07 a second firing in a slot that already ran runs no slot again")
    void secondFiringInSameSlotRunsNothing() {
        MutableClock clock = new MutableClock(WEDNESDAY_10_00.toInstant(), BERLIN);
        SlotScheduledTask scheduler = overrunningScheduler(clock);

        scheduler.execute();
        clock.set(WEDNESDAY_10_00.withHour(11).withMinute(30));
        scheduler.execute();
        scheduler.execute();
        clock.set(WEDNESDAY_10_00.withHour(12));
        scheduler.registerTask(task("slot24", 24, TaskList.EVERYDAY));
        scheduler.execute();

        assertThat(runs).containsExactly("slot20", "slot21", "slot22", "slot23", "slot24");
    }

    @Test
    @DisplayName("L5-07 a catch-up across midnight runs the new day's missed slots under that day's weekday rule")
    void catchUpAcrossMidnightUsesNewDaysWeekdayRule() {
        // 2026-11-20 is a Friday, 2026-11-21 a Saturday.
        ZonedDateTime friday2330 = ZonedDateTime.of(2026, 11, 20, 23, 30, 0, 0, BERLIN);
        MutableClock clock = new MutableClock(friday2330.toInstant(), BERLIN);
        SlotScheduledTask scheduler = scheduler(clock, true);
        scheduler.registerTask(task("slot47", 47, TaskList.EVERYDAY,
                () -> clock.set(ZonedDateTime.of(2026, 11, 21, 0, 40, 0, 0, BERLIN))));
        scheduler.registerTask(task("weekdaysOnly0", 0, TaskList.WEEKDAY));
        scheduler.registerTask(task("everyDay0", 0, TaskList.EVERYDAY));
        scheduler.registerTask(task("everyDay1", 1, TaskList.EVERYDAY));
        scheduler.registerTask(task("everyDay2", 2, TaskList.EVERYDAY));

        scheduler.execute();
        clock.set(ZonedDateTime.of(2026, 11, 21, 1, 0, 0, 0, BERLIN));
        scheduler.execute();

        assertThat(runs).containsExactly("slot47", "everyDay0", "everyDay1", "everyDay2");
    }

    @Test
    @DisplayName("L5-07 a catch-up after a gap of more than a day runs each slot number once")
    void catchUpAfterMoreThanADayRunsEachSlotNumberOnce() {
        MutableClock clock = new MutableClock(WEDNESDAY_10_00.toInstant(), BERLIN);
        SlotScheduledTask scheduler = scheduler(clock, true);
        for (int slot = 0; slot < 48; slot++) {
            scheduler.registerTask(task("slot" + slot, slot, TaskList.EVERYDAY));
        }

        scheduler.execute();
        // Thursday 10:30 is slot 21; the catch-up covers the 48 slot starts ending there, from Wednesday 11:00.
        clock.set(ZonedDateTime.of(2026, 11, 19, 10, 30, 0, 0, BERLIN));
        scheduler.execute();

        List<String> expected = new ArrayList<>();
        expected.add("slot20");
        for (int slot = 22; slot < 48; slot++) {
            expected.add("slot" + slot);
        }
        for (int slot = 0; slot <= 21; slot++) {
            expected.add("slot" + slot);
        }
        assertThat(expected).hasSize(49);
        assertThat(runs).containsExactlyElementsOf(expected);
    }

    @Test
    @DisplayName("L5-07 on the spring change the missing local slots 4 and 5 run late at the 03:00 firing, then 6 on time")
    void springForwardRunsMissingSlotsAtThreeOClock() {
        // Sunday 2026-03-29: 02:00 CET jumps to 03:00 CEST, so the local slot starts 02:00 and 02:30 do not exist.
        MutableClock clock = new MutableClock(Instant.parse("2026-03-29T00:30:00Z"), BERLIN);
        SlotScheduledTask scheduler = everyDaySlotsTwoToEight(clock);
        List<String> day = new ArrayList<>();

        LogCapture schedulerLog = LogCapture.attach(SlotScheduledTask.class);
        try (schedulerLog) {
            List<String> at0130Cet = fire(scheduler, clock, "2026-03-29T00:30:00Z");
            assertThat(at0130Cet).as("runs of the 01:30 CET firing").containsExactly("slot3");
            day.addAll(at0130Cet);

            List<String> at0300Cest = fire(scheduler, clock, "2026-03-29T01:00:00Z");
            assertThat(at0300Cest).as("runs of the 03:00 CEST firing").containsExactly("slot4", "slot5", "slot6");
            day.addAll(at0300Cest);

            List<String> at0330Cest = fire(scheduler, clock, "2026-03-29T01:30:00Z");
            assertThat(at0330Cest).as("runs of the 03:30 CEST firing").containsExactly("slot7");
            day.addAll(at0330Cest);
        }

        assertThat(day).as("runs of the whole spring night, one per slot")
                .containsExactly("slot3", "slot4", "slot5", "slot6", "slot7");
        List<String> lateLines = schedulerLog.messages().stream()
                .filter(message -> message.contains(" late"))
                .toList();
        assertThat(lateLines).as("late WARN lines of the spring night").hasSize(2);
        assertThat(lateLines.get(0)).as("first late WARN line").startsWith("Running slot 4 ");
        assertThat(lateLines.get(1)).as("second late WARN line").startsWith("Running slot 5 ");
    }

    @Test
    @DisplayName("L5-07 on the autumn change the repeated local hour runs nothing, then 03:00 CET runs slot 6 only")
    void autumnBackRunsRepeatedHourOnce() {
        // Sunday 2026-10-25: 03:00 CEST falls back to 02:00 CET, so the local hour 02:00 to 03:00 comes twice.
        MutableClock clock = new MutableClock(Instant.parse("2026-10-24T23:30:00Z"), BERLIN);
        SlotScheduledTask scheduler = everyDaySlotsTwoToEight(clock);
        List<String> night = new ArrayList<>();
        List<String> changeFirings = new ArrayList<>();

        LogCapture schedulerLog = LogCapture.attach(SlotScheduledTask.class);
        try (schedulerLog) {
            List<String> at0130Cest = fire(scheduler, clock, "2026-10-24T23:30:00Z");
            assertThat(at0130Cest).as("runs of the 01:30 CEST firing").containsExactly("slot3");
            night.addAll(at0130Cest);

            List<String> at0200Cest = fire(scheduler, clock, "2026-10-25T00:00:00Z");
            assertThat(at0200Cest).as("runs of the first 02:00 (CEST) firing").containsExactly("slot4");
            changeFirings.addAll(at0200Cest);

            List<String> at0230Cest = fire(scheduler, clock, "2026-10-25T00:30:00Z");
            assertThat(at0230Cest).as("runs of the first 02:30 (CEST) firing").containsExactly("slot5");
            changeFirings.addAll(at0230Cest);

            List<String> at0200Cet = fire(scheduler, clock, "2026-10-25T01:00:00Z");
            assertThat(at0200Cet).as("runs of the second 02:00 (CET) firing").isEmpty();
            changeFirings.addAll(at0200Cet);

            List<String> at0230Cet = fire(scheduler, clock, "2026-10-25T01:30:00Z");
            assertThat(at0230Cet).as("runs of the second 02:30 (CET) firing").isEmpty();
            changeFirings.addAll(at0230Cet);

            List<String> at0300Cet = fire(scheduler, clock, "2026-10-25T02:00:00Z");
            assertThat(at0300Cet).as("runs of the 03:00 CET firing").containsExactly("slot6");
            changeFirings.addAll(at0300Cet);
            night.addAll(changeFirings);

            List<String> at0330Cet = fire(scheduler, clock, "2026-10-25T02:30:00Z");
            assertThat(at0330Cet).as("runs of the 03:30 CET firing").containsExactly("slot7");
            night.addAll(at0330Cet);
        }

        assertThat(changeFirings).as("runs of the five firings from 02:00 CEST to 03:00 CET")
                .containsExactly("slot4", "slot5", "slot6");
        assertThat(night).as("runs of the whole autumn night, one per slot")
                .containsExactly("slot3", "slot4", "slot5", "slot6", "slot7");
        List<String> lateLines = schedulerLog.messages().stream()
                .filter(message -> message.contains(" late"))
                .toList();
        assertThat(lateLines).as("late WARN lines of the autumn night").isEmpty();
    }

    /** Sets the clock to {@code utc}, fires the scheduler once and returns the task names that firing ran. */
    private List<String> fire(SlotScheduledTask scheduler, MutableClock clock, String utc) {
        clock.set(Instant.parse(utc));
        runs.clear();
        scheduler.execute();
        return List.copyOf(runs);
    }

    /** A scheduler on {@code clock} with one every-day task per slot 2 to 8, named {@code slot<n>}. */
    private SlotScheduledTask everyDaySlotsTwoToEight(MutableClock clock) {
        SlotScheduledTask scheduler = scheduler(clock, true);
        for (int slot = 2; slot <= 8; slot++) {
            scheduler.registerTask(task("slot" + slot, slot, TaskList.EVERYDAY));
        }
        return scheduler;
    }

    /** Slot 20 overruns from Wednesday 10:00 to 11:15; slots 21 to 23 run every day. */
    private SlotScheduledTask overrunningScheduler(MutableClock clock) {
        SlotScheduledTask scheduler = scheduler(clock, true);
        scheduler.registerTask(task("slot20", 20, TaskList.EVERYDAY,
                () -> clock.set(WEDNESDAY_10_00.withHour(11).withMinute(15))));
        scheduler.registerTask(task("slot21", 21, TaskList.EVERYDAY));
        scheduler.registerTask(task("slot22", 22, TaskList.EVERYDAY));
        scheduler.registerTask(task("slot23", 23, TaskList.EVERYDAY));
        return scheduler;
    }
}
