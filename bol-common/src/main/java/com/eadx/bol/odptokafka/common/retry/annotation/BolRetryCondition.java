package com.eadx.bol.odptokafka.common.retry.annotation;

import java.lang.annotation.ElementType;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;

/**
 * Guards a method of a Spring bean through {@code BolConditionAspect}: while a {@link BolRetry} method whose
 * {@link BolRetry#condition()} has the same name is being retried in the same Spring context, a call of the guarded
 * method throws a {@code BolRuntimeConditionException} naming the method and the condition, and the method body does
 * not run. Otherwise the call proceeds unchanged. Only calls through the Spring proxy are guarded.
 */
@Target({ElementType.METHOD})
@Retention(RetentionPolicy.RUNTIME)
public @interface BolRetryCondition {
    /**
     * The condition name, matched exactly against the {@link BolRetry#condition()} of the retries in flight.
     *
     * @return the condition name; required
     */
    String condition();
}
