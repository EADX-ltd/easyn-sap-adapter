package com.eadx.bol.odptokafka.adapter.tasks.slot;

import lombok.Getter;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import com.eadx.bol.odptokafka.adapter.tasks.SchedulersProperties;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.time.Clock;
import java.time.DayOfWeek;
import java.time.LocalDateTime;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

import static com.eadx.bol.odptokafka.common.util.Execution.runCatching;
import static com.eadx.bol.odptokafka.adapter.util.Measuring.runMeasuring;
import static com.eadx.bol.odptokafka.adapter.tasks.time.TimeUtils.CET_ZONE;
import static com.eadx.bol.odptokafka.adapter.tasks.time.TimeUtils.CET_ZONE_ID;

/**
 * Runs the registered slot tasks every half hour. A slot is a half hour of the day in Europe/Berlin local time,
 * numbered hour * 2 + minute / 30 (0 to 47).
 * <p>
 * The cron trigger skips the firings that fell due while {@link #execute()} was still running, so a slot that
 * overruns would make the following slots never run. The scheduler therefore remembers the start of the last slot
 * it ran and, at each firing, runs every slot after that one up to the current slot, in order, once each. The first
 * firing after start-up runs only the current slot. A firing in a slot that already ran runs nothing. A catch-up
 * covers at most one day (the 48 slot starts ending at the current one); older missed slots are dropped with a
 * warning. Each caught-up slot runs the tasks whose {@link TaskList} runs on that slot's own date.
 * <p>
 * Daylight saving: on the autumn change the repeated local hour runs nothing, since its slots already ran; on the
 * spring change the local slot starts that do not exist (slots 4 and 5) run at the 03:00 firing.
 * <p>
 * Failures: each task runs in its own catch. A task that throws is logged with its slot and the task, and the slot
 * goes on with its next task; the slot still counts as run. A one-time task is removed after the run of its slot
 * whether it threw or not, so it never runs twice.
 */
@Component
@Slf4j
@ConditionalOnProperty(name = "s4.scheduler.enabled", havingValue = "true")
@EnableConfigurationProperties(SchedulersProperties.class)
public class SlotScheduledTask {

    private final boolean schedulerEnabled;

    @Getter
    private final List<SlotTask> taskList = new CopyOnWriteArrayList<>();
    private final List<SlotTask> oneTimeTaskList = new CopyOnWriteArrayList<>();

    private static final int SLOT_MINUTES = 30;
    /** Slots of a day, numbered 0 to {@code SLOTS_PER_DAY - 1}. */
    public static final int SLOTS_PER_DAY = 48;

    private final Clock clock;

    /**
     * Start of the last slot run, local Europe/Berlin time; null before the first firing. Volatile because the
     * scheduler's thread pool may run successive firings on different threads.
     */
    private volatile LocalDateTime lastSlotStart;

    /**
     * Creates the slot scheduler on the system clock of the Europe/Berlin zone.
     *
     * @param schedulers the scheduler switch; a disabled one makes every firing a no-op
     */
    @Autowired
    public SlotScheduledTask(SchedulersProperties schedulers) {
        this(schedulers.enabled(), Clock.system(CET_ZONE));
    }

    /**
     * Creates the slot scheduler on the given clock.
     *
     * @param schedulerEnabled whether a firing runs slots; false makes every firing a no-op
     * @param clock the clock a firing reads the current slot from
     */
    public SlotScheduledTask(boolean schedulerEnabled, Clock clock) {
        this.schedulerEnabled = schedulerEnabled;
        this.clock = clock;
    }

    /**
     * One firing, at :00 and :30 Europe/Berlin: runs the current slot and the slots missed since the last one run, as
     * the class comment describes; does nothing when the scheduler is disabled. Per slot the one-time tasks of the
     * slot run first, then the regular tasks whose task list runs on the slot's date, with the clock time of the run
     * (epoch ms) as their delete cutoff. Each task runs in its own catch: a task that throws is logged with its slot
     * and the task, and the slot goes on with its next task. The one-time tasks of the slot are removed after the run
     * whether they threw or not. Each group logs a timing line.
     */
    @Scheduled(cron = "0 0/30 * * * ?", zone = CET_ZONE_ID)
    public void execute() {
        if (!schedulerEnabled) {
            return;
        }

        LocalDateTime current = slotStart(LocalDateTime.now(clock));
        for (LocalDateTime start : slotsToRun(current)) {
            if (!start.equals(current)) {
                log.warn("Running slot {} of {} late, missed while an earlier slot was running",
                        slotNumber(start), start.toLocalDate());
            }
            runSlot(start);
            lastSlotStart = start;
        }
    }

    /**
     * Adds a regular task: from the next firing on it runs in its slot on every day its task list runs on, and it is
     * never removed.
     *
     * @param task the task, with its slot number and task list
     */
    public void registerTask(SlotTask task) {
        taskList.add(task);
    }

    /**
     * Adds a one-time task: it runs in the next run of its slot, on any day, and is removed after that run.
     *
     * @param task the task, with its slot number
     */
    public void registerOneTimeTask(SlotTask task) {
        oneTimeTaskList.add(task);
    }

    private static LocalDateTime slotStart(LocalDateTime time) {
        return time.truncatedTo(ChronoUnit.HOURS).plusMinutes((long) (time.getMinute() / SLOT_MINUTES) * SLOT_MINUTES);
    }

    private static int slotNumber(LocalDateTime slotStart) {
        return slotStart.getHour() * 2 + slotStart.getMinute() / SLOT_MINUTES;
    }

    private List<LocalDateTime> slotsToRun(LocalDateTime current) {
        List<LocalDateTime> starts = new ArrayList<>();
        if (lastSlotStart == null) {
            starts.add(current);
            return starts;
        }
        if (!current.isAfter(lastSlotStart)) {
            return starts;
        }
        LocalDateTime firstMissed = lastSlotStart.plusMinutes(SLOT_MINUTES);
        LocalDateTime windowStart = current.minusMinutes((long) (SLOTS_PER_DAY - 1) * SLOT_MINUTES);
        LocalDateTime from = firstMissed;
        if (firstMissed.isBefore(windowStart)) {
            log.warn("Slot catch-up is capped at one day: dropping slots {} ({}) to {} ({})",
                    slotNumber(firstMissed), firstMissed,
                    slotNumber(windowStart.minusMinutes(SLOT_MINUTES)), windowStart.minusMinutes(SLOT_MINUTES));
            from = windowStart;
        }
        for (LocalDateTime start = from; !start.isAfter(current); start = start.plusMinutes(SLOT_MINUTES)) {
            starts.add(start);
        }
        return starts;
    }

    private void runSlot(LocalDateTime start) {
        int slot = slotNumber(start);
        long now = clock.millis();

        executeOneTimeTasks(slot);
        executeRegularTasks(start.getDayOfWeek(), slot, now);
    }

    private void executeRegularTasks(DayOfWeek day, int slot, long now) {
        List<SlotTask> slotTasks = taskList.stream()
                .filter(task -> task.getTaskList().runsOn(day))
                .filter(task -> task.getSlotNumber() == slot)
                .map(task -> task.withDeleteBefore(now))
                .toList();

        runMeasuring(() -> slotTasks.forEach(task -> runTask("regular", slot, task)),
                String.format("Executing slot %s", slot));
    }

    private void executeOneTimeTasks(int slot) {
        List<SlotTask> slotTasks = oneTimeTaskList.stream()
                .filter(task -> task.getSlotNumber() == slot)
                .toList();

        runMeasuring(() -> slotTasks.forEach(task -> runTask("one-time", slot, task)),
                String.format("Executing one time tasks in slot %s", slot));

        slotTasks.forEach(oneTimeTaskList::remove);
        log.debug("One-time tasks of slot {}: {} run and removed, {} left", slot, slotTasks.size(),
                oneTimeTaskList.size());
    }

    private static void runTask(String kind, int slot, SlotTask task) {
        runCatching(log, kind + " task " + task + " of slot " + slot, task::execute);
    }
}
