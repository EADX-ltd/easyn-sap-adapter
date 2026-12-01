package com.eadx.bol.odptokafka.common.retry;

import static org.junit.jupiter.api.Assertions.assertEquals;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

/**
 * The condition name {@link RetryConditions#ODP_CONNECTION}: a {@code @BolRetry} method and the
 * {@code @BolRetryCondition} methods it guards meet under this exact value.
 */
class RetryConditionsTest {

    @Test
    @DisplayName("ODP_CONNECTION names the odp-connection retry condition")
    void odpConnectionNamesTheOdpConnectionCondition() {
        assertEquals("odp-connection", RetryConditions.ODP_CONNECTION);
    }
}
