package com.eadx.bol.odptokafka.common.retry.annotation;

import com.eadx.bol.odptokafka.common.retry.BolBackOffPolicy;
import com.eadx.bol.odptokafka.common.retry.BolRecoveryCallback;
import com.eadx.bol.odptokafka.common.retry.BolRetryListener;
import com.eadx.bol.odptokafka.common.retry.BolRetryPolicy;
import com.eadx.bol.odptokafka.common.retry.pregenerated.NoopRecoveryCallback;

import java.lang.annotation.ElementType;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;

/**
 * Retries a method of a Spring bean through {@code BolRetryAspect}: each call runs in a Spring Retry template built
 * on the first call of the method and reused for every later call of the same target class and method name.
 * Only calls through the Spring proxy are retried; a call from inside the same bean is not.
 *
 * <p>Every class named here is looked up as a Spring bean of the caller's context by its type, so the call fails
 * with a {@code NoSuchBeanDefinitionException} on first use if no such bean exists. A checked exception of an attempt
 * reaches the policy wrapped in a {@code BolRuntimeException} (the original as cause); a {@link RuntimeException} as
 * thrown. An {@link Error} ends the retry after the first attempt and reaches the caller unchanged, without recovery.
 */
@Target({ElementType.METHOD})
@Retention(RetentionPolicy.RUNTIME)
public @interface BolRetry {
    /**
     * The policy bean that decides, from the exception of a failed attempt and the attempt count, whether another
     * attempt runs.
     *
     * @return the bean type of the retry policy; no default
     */
    Class<? extends BolRetryPolicy> retryPolicy();

    /**
     * The back-off bean that decides how long the thread sleeps between two attempts.
     *
     * @return the bean type of the back-off policy; no default
     */
    Class<? extends BolBackOffPolicy> backOffPolicy();

    /**
     * The callback bean that runs once the policy gives up; its return value becomes the method's return value, and
     * an exception it throws reaches the caller.
     *
     * @return the bean type of the recovery callback; by default {@link NoopRecoveryCallback}, which makes the method
     *         return {@code null} and logs the last exception once at WARN instead of rethrowing it
     */
    Class<? extends BolRecoveryCallback> recoveryCallback() default NoopRecoveryCallback.class;

    /**
     * The listener beans told of every open, failed attempt, success and close of the retry; each sees the
     * operation name {@code <DeclaringClass>.<method>} under {@code RetryContext.NAME}.
     *
     * @return the bean types of the listeners, opened in this order (Spring Retry reports errors and the close in
     *         reverse order); empty by default, meaning nothing is logged
     */
    Class<? extends BolRetryListener>[] retryListeners() default {};

    /**
     * The name of a condition that holds while this method is being retried: from the call until an attempt
     * succeeds or the recovery callback runs, every method annotated {@link BolRetryCondition} with the same name
     * fails at once with a {@code BolRuntimeConditionException} instead of running.
     *
     * @return the condition name; empty or blank by default, meaning no condition is set
     */
    String condition() default "";
}
