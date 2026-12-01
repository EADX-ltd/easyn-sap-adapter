package com.eadx.bol.odptokafka.common.retry.pregenerated;

import com.eadx.bol.odptokafka.common.retry.BolRetryListener;
import lombok.extern.slf4j.Slf4j;
import org.springframework.retry.RetryCallback;
import org.springframework.retry.RetryContext;

/**
 * Logs the course of a retried operation under the operation's name ({@link RetryContext#NAME}): open and success at
 * DEBUG, each failed attempt at WARN, exhausted attempts once at ERROR.
 */
@Slf4j
public class LoggingRetryListener implements BolRetryListener {

    private static final String UNNAMED_OPERATION = "unnamed operation";

    @Override
    public <T, E extends Throwable> boolean open(RetryContext context, RetryCallback<T, E> callback) {
        log.debug("Starting retry operation {}.", operationName(context));
        return true;
    }

    @Override
    public <T, E extends Throwable> void close(RetryContext context, RetryCallback<T, E> callback, Throwable throwable) {
        if (throwable == null) {
            log.debug("Retry operation {} completed successfully.", operationName(context));
        } else {
            log.error("Retry operation {} failed. All {} attempts exhausted.", operationName(context),
                    context.getRetryCount());
        }
    }

    @Override
    public <T, E extends Throwable> void onError(RetryContext context, RetryCallback<T, E> callback, Throwable throwable) {
        int attemptNumber = context.getRetryCount();
        log.warn("Retry operation {} failed. Attempt number {} failed", operationName(context), attemptNumber, throwable);
    }

    private static String operationName(RetryContext context) {
        Object name = context.getAttribute(RetryContext.NAME);
        return name == null ? UNNAMED_OPERATION : name.toString();
    }

}
