package com.eadx.bol.odptokafka.adapter.retry;

import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * The SAP retry settings, under the prefix {@code sap.retry}: how often a failed SAP call is tried and how long the exponential
 * back-off waits between the tries.
 *
 * @param maxAttempts the number of attempts, the first call included
 * @param backoff the back-off between the attempts, under the prefix {@code sap.retry.backoff}
 */
@ConfigurationProperties("sap.retry")
public record SapRetryProperties(Integer maxAttempts, Backoff backoff) {

    /**
     * The exponential back-off between SAP retry attempts.
     *
     * @param initialIntervalMs the wait before the second attempt, in milliseconds
     * @param multiplier the factor applied to the wait after each attempt
     * @param maxIntervalMs the longest wait, in milliseconds
     */
    public record Backoff(Long initialIntervalMs, Double multiplier, Long maxIntervalMs) {
    }
}
