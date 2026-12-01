package com.eadx.bol.odptokafka.app.settings;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertFalse;

import com.eadx.bol.odptokafka.adapter.odp.impl.JcoClientProperties;
import com.eadx.bol.odptokafka.adapter.odp.impl.OdpDataProviderImpl;
import java.util.Map;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.boot.context.properties.EnableConfigurationProperties;

/**
 * {@link JcoClientProperties} binds the {@code jco.client.*} logon settings of {@link OdpDataProviderImpl}, from the
 * defaults of {@code common.properties} and {@code application-ms.properties} and from the environment names of the
 * README settings table, and its {@code toString()} shows no password.
 */
class JcoClientPropertiesTest {

    private static final String PASSWORD = "logon-secret-5";

    @Test
    @DisplayName("binds the defaults of common.properties; the message-server keys are absent without profile ms")
    void bindsTheDefaults() {
        SettingsRunner.withFiles()
                .withUserConfiguration(Config.class)
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    // README rows of jco.client.*: lang en, r3name S4H; client, user, passwd, sysnr and ashost
                    // required, no default (empty in common.properties); mshost, msserv, group only in
                    // application-ms.properties
                    assertThat(context.getBean(JcoClientProperties.class)).isEqualTo(new JcoClientProperties(
                            "", "", "", "en", "", "S4H", "", null, null, null));
                });
    }

    @Test
    @DisplayName("binds the defaults of application-ms.properties with profile ms")
    void bindsTheMessageServerDefaults() {
        SettingsRunner.withProfile("ms", Map.of())
                .withUserConfiguration(Config.class)
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    // README rows of jco.client.group, msserv, mshost: empty or required with profile ms, no default
                    assertThat(context.getBean(JcoClientProperties.class)).isEqualTo(new JcoClientProperties(
                            "", "", "", "en", "", "S4H", "", "", "", ""));
                });
    }

    @Test
    @DisplayName("binds the README env names, with profile ms for the message-server keys")
    void bindsTheReadmeEnvNames() {
        // the README lists one name per key: the legacy name, which is also the Spring Boot name of the key
        SettingsRunner.withProfile("ms", Map.of(
                        "JCO_CLIENT_CLIENT", "001",
                        "JCO_CLIENT_USER", "logon-user",
                        "JCO_CLIENT_PASSWD", PASSWORD,
                        "JCO_CLIENT_LANG", "de",
                        "JCO_CLIENT_SYSNR", "42",
                        "JCO_CLIENT_R3NAME", "TST",
                        "JCO_CLIENT_ASHOST", "ashost.invalid",
                        "JCO_CLIENT_MSHOST", "mshost.invalid",
                        "JCO_CLIENT_MSSERV", "3600",
                        "JCO_CLIENT_GROUP", "PUBLIC"))
                .withUserConfiguration(Config.class)
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    assertThat(context.getBean(JcoClientProperties.class)).isEqualTo(new JcoClientProperties(
                            "001", "logon-user", PASSWORD, "de", "42", "TST", "ashost.invalid",
                            "mshost.invalid", "3600", "PUBLIC"));
                });
    }

    @Test
    @DisplayName("toString shows no password")
    void toStringHidesThePassword() {
        String text = new JcoClientProperties("001", "logon-user", PASSWORD, "de", "42", "TST", "ashost.invalid",
                null, null, null).toString();
        assertFalse(text.contains(PASSWORD), "toString() shows component passwd");
    }

    @EnableConfigurationProperties(JcoClientProperties.class)
    static class Config {
    }
}
