package com.eadx.bol.odptokafka.adapter.tasks.slot;

import java.util.Arrays;
import java.util.List;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;

/**
 * The S/4 settings under the prefix {@code s4}: the S/4 scheduler role flag, the two slot task lists and the tables
 * left out of the daily statistics.
 *
 * @param scheduler  the S/4 scheduler settings, under {@code s4.scheduler}
 * @param task       the slot task settings, under {@code s4.task}
 * @param statistics the statistics settings, under {@code s4.statistics}
 */
@ConfigurationProperties("s4")
public record S4Properties(@DefaultValue Scheduler scheduler, @DefaultValue Task task,
                           @DefaultValue Statistics statistics) {

    /**
     * The S/4 scheduler settings, under the prefix {@code s4.scheduler}.
     *
     * @param enabled the S/4 scheduler role flag as configured, from {@code s4.scheduler.enabled}; kept as the
     *                {@code String} the role configuration exposes
     */
    public record Scheduler(String enabled) {
    }

    /**
     * The slot task settings, under the prefix {@code s4.task}.
     *
     * @param list the two slot task lists, under {@code s4.task.list}
     */
    public record Task(@DefaultValue TaskList list) {
    }

    /**
     * The two slot task lists, under the prefix {@code s4.task.list}.
     *
     * @param weekDay  the task list that runs on weekdays only, from {@code s4.task.list.week-day}
     * @param everyDay the task list that runs every day, from {@code s4.task.list.every-day}
     */
    public record TaskList(String weekDay, String everyDay) {
    }

    /**
     * The statistics settings, under the prefix {@code s4.statistics}.
     *
     * @param tables the statistics table settings, under {@code s4.statistics.tables}
     */
    public record Statistics(@DefaultValue Tables tables) {
    }

    /**
     * The statistics table settings, under the prefix {@code s4.statistics.tables}.
     *
     * @param exclude the comma-separated tables a load listener leaves out of its per-load statistics, from
     *                {@code s4.statistics.tables.exclude}
     */
    public record Tables(String exclude) {

        /**
         * Splits {@link #exclude()} at every comma, as {@code String.split(",")} does: an empty value gives one empty
         * element, and no element is trimmed.
         *
         * @return the excluded tables in configured order
         */
        public List<String> excludedTables() {
            return Arrays.asList(exclude.split(","));
        }
    }
}
