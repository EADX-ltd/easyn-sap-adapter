package com.eadx.bol.odptokafka.app.settings;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertFalse;

import com.eadx.bol.odptokafka.common.security.basic.BasicAuthProperties;
import com.eadx.bol.odptokafka.common.security.basic.BasicWebSecurityConfigurerAdapter;
import java.util.Map;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.boot.context.properties.EnableConfigurationProperties;

/**
 * {@link BasicAuthProperties} binds the {@code application.basic.auth.*} credentials of
 * {@link BasicWebSecurityConfigurerAdapter}, from the defaults of {@code runtime.properties} and from the environment
 * names of the README settings table, and its {@code toString()} shows no password.
 */
class BasicAuthPropertiesTest {

    private static final String OPERATOR_PASSWORD = "operator-secret-7";
    private static final String READER_PASSWORD = "reader-secret-9";

    @Test
    @DisplayName("binds the defaults of runtime.properties")
    void bindsTheDefaults() {
        SettingsRunner.withFiles()
                .withUserConfiguration(Config.class)
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    // README table rows of application.basic.auth.*: required, no default (empty in runtime.properties)
                    assertThat(context.getBean(BasicAuthProperties.class))
                            .isEqualTo(new BasicAuthProperties("", "", new BasicAuthProperties.Read("", "")));
                });
    }

    @Test
    @DisplayName("binds the README legacy env names")
    void bindsTheReadmeLegacyEnvNames() {
        SettingsRunner.withEnv(Map.of(
                        "BOL_BASIC_AUTH_USERNAME", "operator",
                        "BOL_BASIC_AUTH_PASSWORD", OPERATOR_PASSWORD,
                        "BOL_BASIC_AUTH_READ_USERNAME", "reader",
                        "BOL_BASIC_AUTH_READ_PASSWORD", READER_PASSWORD))
                .withUserConfiguration(Config.class)
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    assertThat(context.getBean(BasicAuthProperties.class)).isEqualTo(new BasicAuthProperties(
                            "operator", OPERATOR_PASSWORD, new BasicAuthProperties.Read("reader", READER_PASSWORD)));
                });
    }

    @Test
    @DisplayName("binds the README Spring Boot env names")
    void bindsTheReadmeBootEnvNames() {
        SettingsRunner.withEnv(Map.of(
                        "APPLICATION_BASIC_AUTH_USERNAME", "operator",
                        "APPLICATION_BASIC_AUTH_PASSWORD", OPERATOR_PASSWORD,
                        "APPLICATION_BASIC_AUTH_READ_USERNAME", "reader",
                        "APPLICATION_BASIC_AUTH_READ_PASSWORD", READER_PASSWORD))
                .withUserConfiguration(Config.class)
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    assertThat(context.getBean(BasicAuthProperties.class)).isEqualTo(new BasicAuthProperties(
                            "operator", OPERATOR_PASSWORD, new BasicAuthProperties.Read("reader", READER_PASSWORD)));
                });
    }

    @Test
    @DisplayName("toString shows neither password")
    void toStringHidesThePasswords() {
        String text = new BasicAuthProperties("operator", OPERATOR_PASSWORD,
                new BasicAuthProperties.Read("reader", READER_PASSWORD)).toString();
        assertFalse(text.contains(OPERATOR_PASSWORD), "toString() shows component password");
        assertFalse(text.contains(READER_PASSWORD), "toString() shows component read.password");
    }

    @EnableConfigurationProperties(BasicAuthProperties.class)
    static class Config {
    }
}
