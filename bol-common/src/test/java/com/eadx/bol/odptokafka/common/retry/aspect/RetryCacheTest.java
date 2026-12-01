package com.eadx.bol.odptokafka.common.retry.aspect;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.retry.support.RetryTemplate;

/** The retry cache, a fresh instance per test. */
class RetryCacheTest {

    private final RetryCache retryCache = new RetryCache();

    @Test
    @DisplayName("L1-07 the cache keeps the first template for a key")
    void keepsFirstTemplate() {
        RetryTemplate first = new RetryTemplate();
        RetryTemplate second = new RetryTemplate();

        retryCache.putRetryTemplate("cache-test-template", first);
        retryCache.putRetryTemplate("cache-test-template", second);

        assertSame(first, retryCache.getRetryTemplate("cache-test-template"));
        assertNull(retryCache.getRetryTemplate("cache-test-unknown"));
    }

    @Test
    @DisplayName("L1-07 the cache adds, finds and removes a condition")
    void addsFindsAndRemovesCondition() {
        assertFalse(retryCache.containsCondition("cache-test-condition"));

        retryCache.putCondition("cache-test-condition");
        assertTrue(retryCache.containsCondition("cache-test-condition"));

        retryCache.removeCondition("cache-test-condition");
        assertFalse(retryCache.containsCondition("cache-test-condition"));
    }
}
