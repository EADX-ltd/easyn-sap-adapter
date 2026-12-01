package com.eadx.bol.odptokafka.app.retry;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.eadx.bol.odptokafka.common.exception.BolRuntimeException;
import com.eadx.bol.odptokafka.adapter.retry.SapRetryPolicy;
import com.eadx.bol.odptokafka.adapter.retry.SapRetryPolicyImpl;
import java.io.IOException;
import java.io.InputStream;
import java.util.Properties;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.retry.RetryContext;

/**
 * Tests that {@code SapRetryPolicyImpl} stops retrying an SAP call after {@code sap.retry.max-attempts} failures, and
 * that the shipped {@code runtime.properties} bounds that retry and enables the health probes. An
 * {@code ApplicationContextRunner} and a read of the properties file from the classpath.
 */
class SapRetryPolicyImplTest {

    private final ApplicationContextRunner runner = new ApplicationContextRunner()
            .withPropertyValues("sap.retry.max-attempts=3")
            .withUserConfiguration(SapRetryPolicyImpl.class);

    @Test
    @DisplayName("the SAP retry stops after the configured attempts")
    void stopsAfterConfiguredAttempts() {
        runner.run(context -> {
            SapRetryPolicy policy = context.getBean(SapRetryPolicy.class);
            RetryContext ctx = afterFailures(policy, 3);
            assertFalse(policy.canRetry(ctx));
        });
    }

    @Test
    @DisplayName("the SAP retry continues below the configured attempts")
    void continuesBelowConfiguredAttempts() {
        runner.run(context -> {
            SapRetryPolicy policy = context.getBean(SapRetryPolicy.class);
            RetryContext ctx = afterFailures(policy, 2);
            assertTrue(policy.canRetry(ctx));
        });
    }

    @Test
    @DisplayName("the shipped configuration bounds the SAP retry and enables the health probes")
    void shippedConfigurationBoundsRetryAndEnablesProbes() throws IOException {
        Properties shipped = new Properties();
        try (InputStream in = getClass().getClassLoader().getResourceAsStream("runtime.properties")) {
            assertNotNull(in, "runtime.properties is on the classpath");
            shipped.load(in);
        }
        assertEquals("${SAP_RETRY_MAX_ATTEMPTS:10}", shipped.getProperty("sap.retry.max-attempts"));
        assertEquals("true", shipped.getProperty("management.endpoint.health.probes.enabled"));
    }

    private static RetryContext afterFailures(SapRetryPolicy policy, int failures) {
        RetryContext ctx = policy.open(null);
        for (int i = 0; i < failures; i++) {
            policy.registerThrowable(ctx, BolRuntimeException.withMessage("logon refused by the test"));
        }
        return ctx;
    }
}
