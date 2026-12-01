package com.eadx.bol.odptokafka.adapter.retry;

import com.eadx.bol.odptokafka.common.retry.BolRetryPolicy;

/**
 * The retry policy of SAP calls: the type a {@code @BolRetry} on a SAP call names (as {@code OdpDataProviderImpl}'s
 * connection set-up does), resolved to the bean {@link SapRetryPolicyImpl}, which tries the call as often as
 * {@link SapRetryProperties#maxAttempts()} says.
 */
public interface SapRetryPolicy extends BolRetryPolicy {

}
