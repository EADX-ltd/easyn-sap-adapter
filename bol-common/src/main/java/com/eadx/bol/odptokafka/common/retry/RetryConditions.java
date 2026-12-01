package com.eadx.bol.odptokafka.common.retry;

/**
 * Condition names shared by a {@code @BolRetry} method and the {@code @BolRetryCondition} methods it guards: while
 * a retry under a name is in flight, a call of a guarded method with the same name throws instead of running.
 * Not instantiable.
 */
public final class RetryConditions {

    private RetryConditions() {
    }

    public static final String ODP_CONNECTION = "odp-connection";

}
