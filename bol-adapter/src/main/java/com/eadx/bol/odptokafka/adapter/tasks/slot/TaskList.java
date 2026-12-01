package com.eadx.bol.odptokafka.adapter.tasks.slot;

import java.time.DayOfWeek;

/**
 * The two S/4 slot task lists, each named by the env var that sets it and knowing the days its tasks run on.
 */
public enum TaskList {

    /** The list whose tasks run Monday to Friday only. */
    WEEKDAY("S4_TASK_LIST_WEEKDAY") {
        @Override
        public boolean runsOn(DayOfWeek day) {
            return day != DayOfWeek.SATURDAY && day != DayOfWeek.SUNDAY;
        }
    },

    /** The list whose tasks run every day. */
    EVERYDAY("S4_TASK_LIST_EVERYDAY") {
        @Override
        public boolean runsOn(DayOfWeek day) {
            return true;
        }
    };

    private final String envVar;

    TaskList(String envVar) {
        this.envVar = envVar;
    }

    /**
     * The name of the env var that sets this list, the name every log line and failure message uses for it.
     *
     * @return the env-var name, for example {@code S4_TASK_LIST_WEEKDAY}
     */
    public String envVar() {
        return envVar;
    }

    /**
     * Whether the tasks of this list run on the given day.
     *
     * @param day the day of the week
     * @return true when the list's tasks run on {@code day}
     */
    public abstract boolean runsOn(DayOfWeek day);
}
