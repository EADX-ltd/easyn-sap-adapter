package com.eadx.bol.odptokafka.app.settings;

import static org.assertj.core.api.Assertions.assertThat;

import com.eadx.bol.odptokafka.adapter.retry.SapBackoffPolicyImpl;
import com.eadx.bol.odptokafka.adapter.retry.SapRetryPolicyImpl;
import com.eadx.bol.odptokafka.adapter.retry.SapRetryProperties;
import java.util.Map;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * {@link SapRetryProperties} binds the {@code sap.retry.*} settings into the SAP retry and back-off policies, from the
 * defaults of {@code runtime.properties} and from the environment names of the README settings table.
 */
class SapRetryPropertiesTest {

    @Test
    @DisplayName("binds the defaults of runtime.properties")
    void bindsTheDefaults() {
        SettingsRunner.withFiles()
                .withUserConfiguration(SapRetryPolicyImpl.class, SapBackoffPolicyImpl.class)
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    // README table rows of sap.retry.* (bol/README.md "Configuration, roles and environment variables")
                    assertThat(context.getBean(SapRetryProperties.class)).isEqualTo(
                            new SapRetryProperties(10, new SapRetryProperties.Backoff(60000L, 1.1, 300000L)));
                    assertThat(context.getBean(SapRetryPolicyImpl.class).getMaxAttempts()).isEqualTo(10);
                    SapBackoffPolicyImpl backoff = context.getBean(SapBackoffPolicyImpl.class);
                    assertThat(backoff.getInitialInterval()).isEqualTo(60000L);
                    assertThat(backoff.getMultiplier()).isEqualTo(1.1);
                    assertThat(backoff.getMaxInterval()).isEqualTo(300000L);
                });
    }

    @ParameterizedTest(name = "binds the README env names, max attempts from {0}")
    @ValueSource(strings = {"SAP_RETRY_MAXATTEMPTS", "SAP_RETRY_MAX_ATTEMPTS"})
    @DisplayName("binds the README env names")
    void bindsTheReadmeEnvNames(String maxAttemptsName) {
        SettingsRunner.withEnv(Map.of(
                        maxAttemptsName, "7",
                        "SAP_RETRY_BACKOFF_INITIALINTERVALMS", "1000",
                        "SAP_RETRY_BACKOFF_MULTIPLIER", "2.0",
                        "SAP_RETRY_BACKOFF_MAXINTERVALMS", "5000"))
                .withUserConfiguration(SapRetryPolicyImpl.class, SapBackoffPolicyImpl.class)
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    assertThat(context.getBean(SapRetryProperties.class)).isEqualTo(
                            new SapRetryProperties(7, new SapRetryProperties.Backoff(1000L, 2.0, 5000L)));
                    assertThat(context.getBean(SapRetryPolicyImpl.class).getMaxAttempts()).isEqualTo(7);
                    SapBackoffPolicyImpl backoff = context.getBean(SapBackoffPolicyImpl.class);
                    assertThat(backoff.getInitialInterval()).isEqualTo(1000L);
                    assertThat(backoff.getMultiplier()).isEqualTo(2.0);
                    assertThat(backoff.getMaxInterval()).isEqualTo(5000L);
                });
    }
}
