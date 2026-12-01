package com.eadx.bol.odptokafka.adapter.tasks.slot;

import java.time.DayOfWeek;
import java.util.Set;

/**
 * The slot plan: answers which tables load on a day of the week. The default load listener ignores it; a listener
 * that tracks loads can aggregate the readiness of a source over these tables.
 */
@FunctionalInterface
public interface SlotPlan {

    /**
     * The tables loaded on the given day.
     *
     * @param day the day of the week
     * @return the SAP names of the tables loaded that day, as the table catalog spells them (an {@code NSDM_V_}
     *         table keeps its prefix)
     */
    Set<String> tablesLoadedOn(DayOfWeek day);
}
