package com.eadx.bol.odptokafka.common.retry;

import org.springframework.retry.RecoveryCallback;

/**
 * The recovery a {@link com.eadx.bol.odptokafka.common.retry.annotation.BolRetry} method names in
 * {@code recoveryCallback}: it runs once the retry policy gives up on an exception, with the last exception in
 * {@code RetryContext.getLastThrowable()}. Its return value becomes the retried method's return value; an exception
 * it throws reaches the caller. It does not run for an {@link Error}. The implementation must be a Spring bean of the
 * caller's context, because the aspect looks it up by type.
 */
public interface BolRecoveryCallback extends RecoveryCallback<Object> {

}
