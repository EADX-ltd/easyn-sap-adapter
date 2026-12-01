package com.eadx.bol.odptokafka.adapter.tasks.slot;

import lombok.Builder;
import lombok.Value;

/**
 * One command of one table, run by {@link SlotScheduledTask} in a numbered slot of the day.
 */
@Value
@Builder(toBuilder = true)
public class SlotTask {

    /** The slot of the day the task runs in. */
    Integer slotNumber;
    /** The task list this task came from, which decides the days it runs on; one-time tasks carry {@link TaskList#EVERYDAY}. */
    TaskList taskList;
    /** The command the task runs, handed {@link #deleteBefore}. */
    CommandWrapper command;
    /** Whether the task runs once and is then removed. */
    Boolean oneTime;
    /** The cutoff handed to {@link #command}; {@code null} until {@link #withDeleteBefore(Long)} sets it. */
    Long deleteBefore;

    /**
     * Runs the command with this task's {@code deleteBefore}.
     */
    public void execute() {
        command.execute(deleteBefore);
    }

    /**
     * Returns a copy of this task that hands {@code deleteBefore} to its command.
     *
     * @param deleteBefore the cutoff the copy passes to its command
     * @return a copy of this task with {@code deleteBefore} set; this task is unchanged
     */
    public SlotTask withDeleteBefore(Long deleteBefore) {
        return toBuilder().deleteBefore(deleteBefore).build();
    }

    /**
     * The work a {@link SlotTask} runs.
     */
    @FunctionalInterface
    public interface CommandWrapper {
        /**
         * Runs the work.
         *
         * @param deleteBefore the cutoff the task hands over
         */
        void execute(long deleteBefore);
    }
}
