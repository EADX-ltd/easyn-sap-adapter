package com.eadx.bol.odptokafka.common.retry.aspect;

import com.eadx.bol.odptokafka.common.retry.BolBackOffPolicy;
import com.eadx.bol.odptokafka.common.retry.BolRetryPolicy;
import com.eadx.bol.odptokafka.common.retry.annotation.BolRetry;
import com.eadx.bol.odptokafka.common.exception.BolRuntimeException;
import org.apache.commons.lang3.ArrayUtils;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.exception.ExceptionUtils;
import org.aspectj.lang.ProceedingJoinPoint;
import org.aspectj.lang.annotation.Around;
import org.aspectj.lang.annotation.Aspect;
import org.aspectj.lang.reflect.MethodSignature;
import org.springframework.beans.BeansException;
import org.springframework.context.ApplicationContext;
import org.springframework.context.ApplicationContextAware;
import org.springframework.retry.RetryCallback;
import org.springframework.retry.RetryContext;
import org.springframework.retry.RetryListener;
import org.springframework.retry.support.RetryTemplate;

import java.lang.reflect.Method;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.stream.Collectors;

import static com.eadx.bol.odptokafka.common.util.Conditions.value;

/**
 * Applies {@link BolRetry}: runs each call of an annotated method in a Spring Retry template whose policy, back-off,
 * listeners and recovery are the beans the annotation names. The template of a method is built on its first call and
 * cached in the {@link RetryCache} under {@code <target class name>.<method name>(<parameter type names>)}, so each
 * overload and each target class has its own template, and the operation its listeners report is
 * {@code <TargetClass>.<method name>}. Registered as a bean by {@code BolRetryConfiguration}.
 */
@Aspect
public class BolRetryAspect implements ApplicationContextAware {

    private final RetryCache retryCache;
    private ApplicationContext applicationContext;

    /**
     * Creates the aspect.
     *
     * @param retryCache the retry templates and in-flight conditions of this context, shared with
     *                   {@link BolConditionAspect}
     */
    public BolRetryAspect(RetryCache retryCache) {
        this.retryCache = retryCache;
    }

    /**
     * Calls the annotated method until an attempt succeeds or the retry policy gives up, then recovers. While the call
     * runs, the annotation's non-blank {@link BolRetry#condition()} is held in the {@link RetryCache}, so that
     * {@link BolConditionAspect} rejects the methods guarded by it; it is released on success and before recovery.
     *
     * @param joinPoint the call of the annotated method
     * @param bolRetry  the method's annotation
     * @return the result of the first successful attempt, or, when the policy gives up, what the recovery callback
     *         returns ({@code null} with the default callback)
     * @throws org.springframework.beans.BeansException if a class the annotation names is not a bean of this context;
     *         raised before any attempt, on every call until the template can be built
     * @throws Throwable an {@link Error} of an attempt, unchanged and without retry or recovery; or what the recovery
     *         callback throws
     */
    @Around("@annotation(bolRetry)")
    public Object around(ProceedingJoinPoint joinPoint, BolRetry bolRetry) throws Throwable {
        Method method = ((MethodSignature) joinPoint.getSignature()).getMethod();
        Class<?> targetClass = joinPoint.getTarget().getClass();
        String parameterTypes = Arrays.stream(method.getParameterTypes())
                .map(Class::getName)
                .collect(Collectors.joining(","));
        String key = targetClass.getName() + "." + method.getName() + "(" + parameterTypes + ")";

        RetryTemplate retryTemplate = retryCache.getRetryTemplate(key);

        if (retryTemplate == null) {
            String operation = targetClass.getSimpleName() + "." + method.getName();
            retryTemplate = createRetryTemplate(bolRetry, operation);
            retryCache.putRetryTemplate(key, retryTemplate);
        }

        var executor = value(bolRetry.condition())
                .matches(StringUtils::isNotBlank);

        executor.then(retryCache::putCondition);

        // An Error ends the retry after the first attempt and reaches the caller unchanged, whatever the policy.
        // A failed attempt is not logged here; the retry listeners named on @BolRetry report it.
        RetryCallback<Object, Throwable> attempt = context -> {
            Object proceed;
            try {
                proceed = joinPoint.proceed();
            } catch (Error error) {
                context.setExhaustedOnly();
                throw error;
            } catch (RuntimeException e) {
                throw e;
            } catch (Exception e) {
                throw new BolRuntimeException(ExceptionUtils.getMessage(e), e);
            }
            executor.then(retryCache::removeCondition);
            return proceed;
        };
        return retryTemplate.execute(attempt,
                context -> {
                    executor.then(retryCache::removeCondition);
                    if (context.getLastThrowable() instanceof Error error) {
                        throw error;
                    }
                    return applicationContext.getBean(bolRetry.recoveryCallback()).recover(context);
                });
    }

    private RetryTemplate createRetryTemplate(BolRetry bolRetry, String operation) {
        RetryTemplate template = new RetryTemplate();

        BolRetryPolicy retryPolicy = applicationContext.getBean(bolRetry.retryPolicy());
        template.setRetryPolicy(retryPolicy);

        BolBackOffPolicy backOffPolicy = applicationContext.getBean(bolRetry.backOffPolicy());
        template.setBackOffPolicy(backOffPolicy);

        // The naming listener opens first, so every listener named on @BolRetry sees the operation name.
        List<RetryListener> listeners = new ArrayList<>();
        listeners.add(new OperationNaming(operation));
        if (ArrayUtils.isNotEmpty(bolRetry.retryListeners())) {
            Arrays.stream(bolRetry.retryListeners())
                    .map(applicationContext::getBean)
                    .forEach(listeners::add);
        }
        template.setListeners(listeners.toArray(RetryListener[]::new));

        return template;
    }

    /**
     * Sets {@link RetryContext#NAME} to the retried operation ({@code <TargetClass>.<method>}) when a retry opens.
     *
     * @param operation the operation name the listeners report
     */
    private record OperationNaming(String operation) implements RetryListener {

        @Override
        public <T, E extends Throwable> boolean open(RetryContext context, RetryCallback<T, E> callback) {
            context.setAttribute(RetryContext.NAME, operation);
            return true;
        }
    }

    @Override
    public void setApplicationContext(ApplicationContext applicationContext) throws BeansException {
        this.applicationContext = applicationContext;
    }
}
