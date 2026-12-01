package com.eadx.bol.odptokafka.common.retry.pregenerated;

import com.eadx.bol.odptokafka.common.retry.BolRecoveryCallback;
import lombok.extern.slf4j.Slf4j;
import org.springframework.retry.RetryContext;

/**
 * The default recovery of {@link com.eadx.bol.odptokafka.common.retry.annotation.BolRetry}: when the retry gives up,
 * the retried method returns {@code null} and the last exception is logged once at WARN, with the operation's name
 * ({@link RetryContext#NAME}) and the attempt count, and not rethrown. A method whose caller must see the failure
 * names another callback. Registered as a bean by {@code BolRetryConfiguration}.
 */
@Slf4j
public class NoopRecoveryCallback implements BolRecoveryCallback {

    private static final String UNNAMED_OPERATION = "unnamed operation";

    /**
     * Logs the failure the retry gave up on at WARN, stack trace included, and recovers to {@code null}.
     *
     * @param context the exhausted retry's context: its name, attempt count and last exception
     * @return {@code null}
     */
    @Override
    public Void recover(RetryContext context) {
        log.warn("Retry operation {} gave up after {} attempts; returning null", operationName(context),
                context.getRetryCount(), context.getLastThrowable());
        return null;
    }

    private static String operationName(RetryContext context) {
        Object name = context.getAttribute(RetryContext.NAME);
        return name == null ? UNNAMED_OPERATION : name.toString();
    }

}
