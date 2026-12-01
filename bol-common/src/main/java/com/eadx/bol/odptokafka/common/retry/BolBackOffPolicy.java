package com.eadx.bol.odptokafka.common.retry;

import org.springframework.retry.backoff.BackOffPolicy;

/**
 * The back-off a {@link com.eadx.bol.odptokafka.common.retry.annotation.BolRetry} method names in
 * {@code backOffPolicy}: it decides how long the calling thread sleeps between two attempts. The implementation must
 * be a Spring bean of the caller's context, because the aspect looks it up by type once, when the method is first
 * called.
 */
public interface BolBackOffPolicy extends BackOffPolicy {
}
