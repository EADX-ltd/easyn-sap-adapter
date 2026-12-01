package com.eadx.bol.odptokafka.app.settings;

import static org.assertj.core.api.Assertions.assertThat;

import com.eadx.bol.odptokafka.adapter.tasks.SchedulersProperties;
import java.util.Map;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.boot.context.properties.EnableConfigurationProperties;

/**
 * {@link SchedulersProperties} binds {@code schedulers.enabled}, from the default of
 * {@code generated.properties} of bol-adapter and from the environment name of the README settings table.
 */
class SchedulersPropertiesTest {

    @Test
    @DisplayName("binds the default of generated.properties")
    void bindsTheDefault() {
        SettingsRunner.withFiles()
                .withUserConfiguration(Config.class)
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    // README row: schedulers.enabled false
                    assertThat(context.getBean(SchedulersProperties.class)).isEqualTo(new SchedulersProperties(false));
                });
    }

    @Test
    @DisplayName("binds the README env name")
    void bindsTheReadmeEnvName() {
        SettingsRunner.withEnv(Map.of("SCHEDULERS_ENABLED", "true"))
                .withUserConfiguration(Config.class)
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    assertThat(context.getBean(SchedulersProperties.class)).isEqualTo(new SchedulersProperties(true));
                });
    }

    @EnableConfigurationProperties(SchedulersProperties.class)
    static class Config {
    }
}
