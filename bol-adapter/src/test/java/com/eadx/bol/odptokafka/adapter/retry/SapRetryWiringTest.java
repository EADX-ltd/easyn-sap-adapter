package com.eadx.bol.odptokafka.adapter.retry;

import com.eadx.bol.odptokafka.adapter.odp.impl.OdpDataProviderImpl;
import com.eadx.bol.odptokafka.adapter.odp.impl.SapTestSettings;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.annotation.ComponentScan;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.FilterType;
import org.springframework.context.annotation.Import;
import org.springframework.retry.backoff.ExponentialBackOffPolicy;
import org.springframework.retry.policy.SimpleRetryPolicy;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;

/**
 * The SAP data provider and its retry and back-off policies are wired from bol-adapter classes alone. The context
 * scans only the provider classes and the policies of the {@code adapter.retry} package; no connection is opened,
 * every host is a reserved {@code .invalid} name.
 */
class SapRetryWiringTest {

    private static final String[] RETRY = {
            "sap.retry.max-attempts=3",
            "sap.retry.backoff.initial-interval-ms=1500",
            "sap.retry.backoff.multiplier=1.5",
            "sap.retry.backoff.max-interval-ms=9000"};

    private final ApplicationContextRunner runner = SapTestSettings.runner(AdapterOnly.class);

    @Test
    @DisplayName("the SAP data provider is wired from bol-adapter alone, with the retry and back-off settings of its"
            + " properties")
    void providerAndPolicies_shouldBeWiredFromAdapterAlone() {
        runner.withPropertyValues(SapTestSettings.common())
                .withPropertyValues(RETRY)
                .run(context -> {
                    assertNotNull(context.getBean(OdpDataProviderImpl.class), "OdpDataProviderImpl bean");
                    SimpleRetryPolicy retry = (SimpleRetryPolicy) context.getBean(SapRetryPolicy.class);
                    ExponentialBackOffPolicy backoff = (ExponentialBackOffPolicy) context.getBean(SapBackoffPolicy.class);
                    assertAll(
                            () -> assertEquals(3, retry.getMaxAttempts(), "sap.retry.max-attempts"),
                            () -> assertEquals(1500L, backoff.getInitialInterval(),
                                    "sap.retry.backoff.initial-interval-ms"),
                            () -> assertEquals(1.5, backoff.getMultiplier(), "sap.retry.backoff.multiplier"),
                            () -> assertEquals(9000L, backoff.getMaxInterval(), "sap.retry.backoff.max-interval-ms"));
                });
    }

    @Configuration
    @Import(SapTestSettings.ProviderScan.class)
    @ComponentScan(basePackageClasses = SapRetryPolicy.class, useDefaultFilters = false,
            includeFilters = @ComponentScan.Filter(type = FilterType.ASSIGNABLE_TYPE,
                    classes = {SapRetryPolicy.class, SapBackoffPolicy.class}))
    static class AdapterOnly {
    }
}
