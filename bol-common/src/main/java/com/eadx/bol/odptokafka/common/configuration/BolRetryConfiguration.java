package com.eadx.bol.odptokafka.common.configuration;

import com.eadx.bol.odptokafka.common.retry.aspect.BolConditionAspect;
import com.eadx.bol.odptokafka.common.retry.aspect.BolRetryAspect;
import com.eadx.bol.odptokafka.common.retry.aspect.RetryCache;
import com.eadx.bol.odptokafka.common.retry.pregenerated.LoggingRetryListener;
import com.eadx.bol.odptokafka.common.retry.pregenerated.NoopRecoveryCallback;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.EnableAspectJAutoProxy;

/**
 * Enables AspectJ auto-proxying, which the two aspects need when no Boot AOP auto-configuration is present.
 */
@Configuration
@EnableAspectJAutoProxy
public class BolRetryConfiguration {

    /**
     * The retry templates and in-flight conditions of this context; their state ends with the context.
     *
     * @return an empty cache
     */
    @Bean
    public RetryCache retryCache() {
        return new RetryCache();
    }

    /**
     * The aspect that runs {@code @BolRetry} methods under a retry template.
     *
     * @param retryCache this context's cache
     * @return the aspect
     */
    @Bean
    public BolRetryAspect bolRetryAspect(RetryCache retryCache) {
        return new BolRetryAspect(retryCache);
    }

    /**
     * The aspect that fails a {@code @BolRetryCondition} method fast while a retried call holds its condition.
     *
     * @param retryCache this context's cache, the one {@link #bolRetryAspect(RetryCache)} writes
     * @return the aspect
     */
    @Bean
    public BolConditionAspect bolConditionAspect(RetryCache retryCache) {
        return new BolConditionAspect(retryCache);
    }

    /**
     * The listener a {@code @BolRetry} method names in {@code retryListeners} to have its retries logged: each failed
     * attempt at WARN with its cause, exhaustion of all attempts at ERROR, start and success at DEBUG. The aspect looks
     * listeners up by class, so this bean must exist for a method that names it.
     *
     * @return the logging listener
     */
    @Bean
    public LoggingRetryListener loggingRetryListener() {
        return new LoggingRetryListener();
    }

    /**
     * The recovery callback {@code @BolRetry} uses by default: when the retry gives up on an exception, the retried
     * method returns {@code null} instead of throwing, and the exception is logged once at WARN, not passed on. An
     * {@link Error} is rethrown before any callback runs.
     *
     * @return the callback that recovers to {@code null}
     */
    @Bean
    public NoopRecoveryCallback noopRecoveryCallback() {
        return new NoopRecoveryCallback();
    }

}
