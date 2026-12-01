package com.eadx.bol.odptokafka.app.settings;

import static org.assertj.core.api.Assertions.assertThat;

import com.eadx.bol.odptokafka.adapter.odp.impl.OdpProperties;
import java.time.Duration;
import java.util.Map;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.boot.context.properties.bind.validation.BindValidationException;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;

/**
 * {@link OdpProperties} binds {@code odp.connection.wait.ms}, {@code odp.load.lock-wait} and
 * {@code odp.services.enabled}, from the defaults of {@code generated.properties} and {@code runtime.properties} and
 * from the environment names of the README settings table; an absent or zero {@code odp.connection.wait.ms} is
 * refused with a binding error that names the key.
 */
class OdpPropertiesTest {

    @Test
    @DisplayName("binds the defaults of generated.properties and runtime.properties")
    void bindsTheDefaults() {
        SettingsRunner.withFiles()
                .withUserConfiguration(Config.class)
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    // README rows: odp.connection.wait.ms 120000, odp.load.lock-wait PT30M, odp.services.enabled false
                    assertThat(context.getBean(OdpProperties.class)).isEqualTo(new OdpProperties(
                            new OdpProperties.Connection(new OdpProperties.Wait(120000L)),
                            new OdpProperties.Load(Duration.ofMinutes(30)),
                            new OdpProperties.Services("false")));
                });
    }

    @Test
    @DisplayName("binds the README env names")
    void bindsTheReadmeEnvNames() {
        SettingsRunner.withEnv(Map.of(
                        "ODP_CONNECTION_WAIT_MS", "5000",
                        "ODP_LOAD_LOCKWAIT", "PT2M",
                        "ODP_SERVICES_ENABLED", "true"))
                .withUserConfiguration(Config.class)
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    assertThat(context.getBean(OdpProperties.class)).isEqualTo(new OdpProperties(
                            new OdpProperties.Connection(new OdpProperties.Wait(5000L)),
                            new OdpProperties.Load(Duration.ofMinutes(2)),
                            new OdpProperties.Services("true")));
                });
    }

    @Test
    @DisplayName("an absent odp.connection.wait.ms stops start-up naming the key")
    void anAbsentConnectionWaitStopsStartUp() {
        // no shipped files: the key is absent
        new ApplicationContextRunner()
                .withUserConfiguration(Config.class)
                .run(context -> {
                    assertThat(context).hasFailed();
                    assertThat(context.getStartupFailure()).rootCause()
                            .isInstanceOf(BindValidationException.class)
                            .hasMessageContaining("odp.connection.wait.ms");
                });
    }

    @Test
    @DisplayName("odp.connection.wait.ms 0 stops start-up naming the key")
    void aConnectionWaitOfZeroStopsStartUp() {
        SettingsRunner.withFiles()
                .withPropertyValues("odp.connection.wait.ms=0")
                .withUserConfiguration(Config.class)
                .run(context -> {
                    assertThat(context).hasFailed();
                    assertThat(context.getStartupFailure()).rootCause()
                            .isInstanceOf(BindValidationException.class)
                            .hasMessageContaining("odp.connection.wait.ms");
                });
    }

    @EnableConfigurationProperties(OdpProperties.class)
    static class Config {
    }
}
