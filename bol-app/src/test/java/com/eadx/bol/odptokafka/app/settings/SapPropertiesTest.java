package com.eadx.bol.odptokafka.app.settings;

import static org.assertj.core.api.Assertions.assertThat;

import com.eadx.bol.odptokafka.adapter.service.base.SapProperties;
import java.util.Map;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.boot.context.properties.EnableConfigurationProperties;

/**
 * {@link SapProperties} binds {@code sap.package-size-bytes} (in bytes), from the default of
 * {@code common.properties} and from both environment names of the README settings table.
 */
class SapPropertiesTest {

    @Test
    @DisplayName("binds the default of common.properties")
    void bindsTheDefault() {
        SettingsRunner.withFiles()
                .withUserConfiguration(Config.class)
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    // README row: sap.package-size-bytes 10000000
                    assertThat(context.getBean(SapProperties.class)).isEqualTo(new SapProperties("10000000"));
                });
    }

    @Test
    @DisplayName("binds the README Boot env name")
    void bindsTheReadmeBootEnvName() {
        SettingsRunner.withEnv(Map.of("SAP_PACKAGESIZEBYTES", "2000000"))
                .withUserConfiguration(Config.class)
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    assertThat(context.getBean(SapProperties.class)).isEqualTo(new SapProperties("2000000"));
                });
    }

    @Test
    @DisplayName("binds the README legacy env name")
    void bindsTheReadmeLegacyEnvName() {
        SettingsRunner.withEnv(Map.of("SAP_PACKAGE_SIZE", "3000000"))
                .withUserConfiguration(Config.class)
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    assertThat(context.getBean(SapProperties.class)).isEqualTo(new SapProperties("3000000"));
                });
    }

    @EnableConfigurationProperties(SapProperties.class)
    static class Config {
    }
}
