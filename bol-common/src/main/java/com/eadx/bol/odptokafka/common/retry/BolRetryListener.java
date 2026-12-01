package com.eadx.bol.odptokafka.common.retry;

import org.springframework.retry.RetryListener;

/**
 * A Spring Retry listener that a {@link com.eadx.bol.odptokafka.common.retry.annotation.BolRetry} method can name in
 * {@code retryListeners}. The implementation must be a Spring bean of the caller's context, because the aspect looks
 * it up by type; the operation name {@code <DeclaringClass>.<method>} is in {@code RetryContext.NAME} when its
 * callbacks run.
 */
public interface BolRetryListener extends RetryListener {
}
