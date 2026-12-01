package com.eadx.bol.odptokafka.adapter.retry;

import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.retry.backoff.ExponentialBackOffPolicy;
import org.springframework.stereotype.Component;

/** The back-off between SAP retry attempts: exponential, as set by {@link SapRetryProperties#backoff()}. */
@Component
@EnableConfigurationProperties(SapRetryProperties.class)
public class SapBackoffPolicyImpl extends ExponentialBackOffPolicy implements SapBackoffPolicy {

    /**
     * Creates the back-off with the configured initial wait, multiplier and longest wait.
     *
     * @param properties the SAP retry settings, whose {@code backoff} part is used
     */
    @SuppressWarnings("this-escape")
    // The setters are ExponentialBackOffPolicy's own and no subclass overrides them; the class stays non-final for
    // Spring's proxies.
    public SapBackoffPolicyImpl(SapRetryProperties properties) {
        SapRetryProperties.Backoff backoff = properties.backoff();
        setInitialInterval(backoff.initialIntervalMs());
        setMultiplier(backoff.multiplier());
        setMaxInterval(backoff.maxIntervalMs());
    }

}
