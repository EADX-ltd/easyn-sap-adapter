package com.eadx.bol.odptokafka.common.retry.aspect;

import com.eadx.bol.odptokafka.common.exception.BolRuntimeConditionException;
import com.eadx.bol.odptokafka.common.retry.annotation.BolRetryCondition;
import org.aspectj.lang.ProceedingJoinPoint;
import org.aspectj.lang.annotation.Around;
import org.aspectj.lang.annotation.Aspect;
import org.aspectj.lang.reflect.MethodSignature;

import static com.eadx.bol.odptokafka.common.util.Conditions.value;


/**
 * Applies {@link BolRetryCondition}: a guarded method fails fast while a {@code @BolRetry} method with the same
 * condition name is being retried. Registered as a bean by {@code BolRetryConfiguration}, sharing that context's
 * {@link RetryCache} with {@link BolRetryAspect}.
 */
@Aspect
public class BolConditionAspect {

    private final RetryCache retryCache;

    /**
     * Creates the aspect.
     *
     * @param retryCache the in-flight conditions written by {@link BolRetryAspect} of the same context
     */
    public BolConditionAspect(RetryCache retryCache) {
        this.retryCache = retryCache;
    }

    /**
     * Runs the guarded method unless its condition is in flight.
     *
     * @param joinPoint         the call of the guarded method
     * @param bolRetryCondition the method's annotation, naming the condition
     * @return what the guarded method returns
     * @throws com.eadx.bol.odptokafka.common.exception.BolRuntimeConditionException if a {@code @BolRetry} method with
     *         the same condition is being retried; the message names the method and the condition, and the guarded
     *         method does not run
     * @throws Throwable whatever the guarded method throws, unchanged
     */
    @Around("@annotation(bolRetryCondition)")
    public Object around(ProceedingJoinPoint joinPoint, BolRetryCondition bolRetryCondition) throws Throwable {

        MethodSignature signature = (MethodSignature) joinPoint.getSignature();

        value(bolRetryCondition.condition())
                .matches(retryCache::containsCondition)
                .thenThrow(() -> BolRuntimeConditionException.withMessage("Call to " + signature.getMethod().getName() + " failed. Condition matched: " + bolRetryCondition.condition()));

        return joinPoint.proceed();
    }

}
