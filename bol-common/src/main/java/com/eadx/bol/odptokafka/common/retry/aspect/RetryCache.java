package com.eadx.bol.odptokafka.common.retry.aspect;

import org.springframework.retry.support.RetryTemplate;

import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/**
 * The retry templates built by {@link BolRetryAspect}, one per target class and retried method signature, and the
 * conditions of the retried calls in flight, read by {@link BolConditionAspect}. One instance is a bean of its Spring context, so its state
 * ends with that context.
 */
public class RetryCache {
    private final Map<String, RetryTemplate> cache = new ConcurrentHashMap<>();
    private final Set<String> conditionCache = ConcurrentHashMap.newKeySet();

    /**
     * Creates an empty cache.
     */
    public RetryCache() {
        // state is held in the instance fields
    }

    void putRetryTemplate(String key, RetryTemplate template) {
        cache.putIfAbsent(key, template);
    }

    RetryTemplate getRetryTemplate(String key) {
        return cache.get(key);
    }

    void putCondition(String condition) {
        conditionCache.add(condition);
    }

    void removeCondition(String condition) {
        conditionCache.remove(condition);
    }

    boolean containsCondition(String condition) {
        return conditionCache.contains(condition);
    }

}
