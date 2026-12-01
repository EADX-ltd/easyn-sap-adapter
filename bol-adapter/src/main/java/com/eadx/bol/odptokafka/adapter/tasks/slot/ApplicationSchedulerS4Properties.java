package com.eadx.bol.odptokafka.adapter.tasks.slot;

import java.util.List;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;

/**
 * The S/4 slot scheduler settings under the prefix {@code application.scheduler.s4}.
 *
 * @param fullLoadViewList the tables the delta poll skips, from {@code application.scheduler.s4.full-load-view-list};
 *                         the comma-separated value binds as a list, and an absent or empty value gives an empty list
 */
@ConfigurationProperties("application.scheduler.s4")
public record ApplicationSchedulerS4Properties(@DefaultValue List<String> fullLoadViewList) {

    /**
     * The tables the delta poll skips; the comma-separated value binds as a list, and an absent or empty value gives
     * an empty list.
     *
     * @return the tables the delta poll skips, in configured order
     */
    public List<String> fullLoadViews() {
        return fullLoadViewList;
    }
}
