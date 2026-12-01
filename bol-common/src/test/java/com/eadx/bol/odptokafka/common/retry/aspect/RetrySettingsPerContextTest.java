package com.eadx.bol.odptokafka.common.retry.aspect;

import static org.junit.jupiter.api.Assertions.assertEquals;

import com.eadx.bol.odptokafka.common.configuration.BolRetryConfiguration;
import com.eadx.bol.odptokafka.common.retry.BolBackOffPolicy;
import com.eadx.bol.odptokafka.common.retry.BolRetryPolicy;
import com.eadx.bol.odptokafka.common.retry.annotation.BolRetry;
import java.io.Serial;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.EnableAspectJAutoProxy;
import org.springframework.retry.backoff.NoBackOffPolicy;
import org.springframework.retry.policy.SimpleRetryPolicy;

/**
 * Two Spring contexts in one JVM retry the same operation, each with the attempt count of its own properties:
 * the retry templates live as long as the context that built them. Nothing is mocked.
 */
class RetrySettingsPerContextTest {

    private static final Logger LOG = LoggerFactory.getLogger(RetrySettingsPerContextTest.class);

    private final ApplicationContextRunner runner = new ApplicationContextRunner()
            .withUserConfiguration(BolRetryConfiguration.class, Config.class);

    @Test
    @DisplayName("two contexts in one JVM retry the same operation with their own attempt counts")
    void eachContextRetriesWithItsOwnSettings() {
        int[] attempts = new int[2];

        runner.withPropertyValues("test.retry.max-attempts=2")
                .run(context -> attempts[0] = callAndCount(context.getBean(RetriedOperation.class)));
        runner.withPropertyValues("test.retry.max-attempts=4")
                .run(context -> attempts[1] = callAndCount(context.getBean(RetriedOperation.class)));

        LOG.info("attempts per context: first={} second={}", attempts[0], attempts[1]);
        assertEquals(2, attempts[0], "attempts in the first context");
        assertEquals(4, attempts[1], "attempts in the second context");
    }

    private static int callAndCount(RetriedOperation operation) {
        operation.call();
        return operation.attempts();
    }

    @Configuration
    @EnableAspectJAutoProxy(proxyTargetClass = true)
    static class Config {

        @Bean
        PropertyRetryPolicy propertyRetryPolicy(@Value("${test.retry.max-attempts}") int maxAttempts) {
            return new PropertyRetryPolicy(maxAttempts);
        }

        @Bean
        NoWait noWait() {
            return new NoWait();
        }

        @Bean
        RetriedOperation retriedOperation() {
            return new RetriedOperation();
        }
    }

    static class PropertyRetryPolicy extends SimpleRetryPolicy implements BolRetryPolicy {

        @Serial
        private static final long serialVersionUID = 1L;

        PropertyRetryPolicy(int maxAttempts) {
            super(maxAttempts);
        }
    }

    static class NoWait extends NoBackOffPolicy implements BolBackOffPolicy {
    }

    static class RetriedOperation {

        private final AtomicInteger attempts = new AtomicInteger();

        // Read through a method: the test holds the class proxy, whose own fields stay unset.
        public int attempts() {
            return attempts.get();
        }

        @BolRetry(retryPolicy = PropertyRetryPolicy.class, backOffPolicy = NoWait.class)
        public void call() {
            attempts.incrementAndGet();
            throw new IllegalStateException("always fails");
        }
    }
}
