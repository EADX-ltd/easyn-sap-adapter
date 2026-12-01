package com.eadx.bol.odptokafka.adapter.retry;

import com.eadx.bol.odptokafka.common.retry.BolBackOffPolicy;

/**
 * The back-off between attempts of a SAP call: the type a {@code @BolRetry} on a SAP call names (as
 * {@code OdpDataProviderImpl}'s connection set-up does), resolved to the bean {@link SapBackoffPolicyImpl}, which
 * waits exponentially longer as {@link SapRetryProperties#backoff()} sets it.
 */
public interface SapBackoffPolicy extends BolBackOffPolicy {

}
