package com.eadx.bol.odptokafka.adapter.tasks;

import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * The scheduler switch under the prefix {@code schedulers}: whether the slot scheduler and the monitoring ticks run.
 *
 * @param enabled whether a scheduled firing does any work, from {@code schedulers.enabled}; false makes every firing
 *                a no-op
 */
@ConfigurationProperties("schedulers")
public record SchedulersProperties(boolean enabled) {
}
