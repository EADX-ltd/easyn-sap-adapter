package com.eadx.bol.odptokafka.common.retry;

import org.springframework.retry.RetryPolicy;

/**
 * The retry policy a {@link com.eadx.bol.odptokafka.common.retry.annotation.BolRetry} method names in
 * {@code retryPolicy}: it decides from the failed attempt's exception and the attempt count whether another attempt
 * runs. A checked exception of the method reaches it wrapped in a
 * {@link com.eadx.bol.odptokafka.common.exception.BolRuntimeException}. The implementation must be a Spring bean of
 * the caller's context, because the aspect looks it up by type once, when the method is first called.
 */
public interface BolRetryPolicy extends RetryPolicy {

}
