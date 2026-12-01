package com.eadx.bol.odptokafka.app.config;

import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * The settings of the scheduler that runs every {@code @Scheduled} method, under the prefix {@code delta.scheduler}.
 *
 * @param pool the thread pool of the scheduler, under the prefix {@code delta.scheduler.pool}
 */
@ConfigurationProperties("delta.scheduler")
public record DeltaSchedulerProperties(Pool pool) {

    /**
     * The thread pool of the scheduler.
     *
     * @param size the number of scheduler threads
     */
    public record Pool(Integer size) {
    }
}
