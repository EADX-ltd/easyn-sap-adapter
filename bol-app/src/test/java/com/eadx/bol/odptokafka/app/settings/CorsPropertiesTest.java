package com.eadx.bol.odptokafka.app.settings;

import static org.assertj.core.api.Assertions.assertThat;

import com.eadx.bol.odptokafka.common.security.basic.BasicWebSecurityConfigurerAdapter;
import com.eadx.bol.odptokafka.common.security.basic.CorsProperties;
import java.util.Map;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.boot.context.properties.EnableConfigurationProperties;

/**
 * {@link CorsProperties} binds {@code application.cors.allowed-origins} of {@link BasicWebSecurityConfigurerAdapter},
 * from the default of {@code common.properties} and from the environment names of the README settings table.
 */
class CorsPropertiesTest {

    @Test
    @DisplayName("binds the default of common.properties")
    void bindsTheDefault() {
        SettingsRunner.withFiles()
                .withUserConfiguration(Config.class)
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    // README table row of application.cors.allowed-origins: empty, no cross-origin access
                    assertThat(context.getBean(CorsProperties.class)).isEqualTo(new CorsProperties(""));
                });
    }

    @Test
    @DisplayName("binds the README legacy env name")
    void bindsTheReadmeLegacyEnvName() {
        SettingsRunner.withEnv(Map.of("BOL_CORS_ALLOWED_ORIGINS", "https://a.example,https://b.example"))
                .withUserConfiguration(Config.class)
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    assertThat(context.getBean(CorsProperties.class))
                            .isEqualTo(new CorsProperties("https://a.example,https://b.example"));
                });
    }

    @Test
    @DisplayName("binds the README Spring Boot env name")
    void bindsTheReadmeBootEnvName() {
        SettingsRunner.withEnv(Map.of("APPLICATION_CORS_ALLOWEDORIGINS", "https://c.example"))
                .withUserConfiguration(Config.class)
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    assertThat(context.getBean(CorsProperties.class)).isEqualTo(new CorsProperties("https://c.example"));
                });
    }

    @EnableConfigurationProperties(CorsProperties.class)
    static class Config {
    }
}
