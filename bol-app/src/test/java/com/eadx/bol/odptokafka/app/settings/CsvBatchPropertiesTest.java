package com.eadx.bol.odptokafka.app.settings;

import static org.assertj.core.api.Assertions.assertThat;

import com.eadx.bol.odptokafka.adapter.service.base.CsvBatchProperties;
import java.util.Map;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.boot.context.properties.bind.validation.BindValidationException;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;

/**
 * {@link CsvBatchProperties} binds {@code csv.file.batch.size}, from the default of {@code runtime.properties} and
 * from the environment name of the README settings table, and refuses an absent or zero value with a binding error
 * that names the key.
 */
class CsvBatchPropertiesTest {

    @Test
    @DisplayName("binds the default of runtime.properties")
    void bindsTheDefault() {
        SettingsRunner.withFiles()
                .withUserConfiguration(Config.class)
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    // README row: csv.file.batch.size 100
                    assertThat(context.getBean(CsvBatchProperties.class)).isEqualTo(new CsvBatchProperties(100));
                });
    }

    @Test
    @DisplayName("binds the README env name")
    void bindsTheReadmeEnvName() {
        SettingsRunner.withEnv(Map.of("CSV_FILE_BATCH_SIZE", "250"))
                .withUserConfiguration(Config.class)
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    assertThat(context.getBean(CsvBatchProperties.class)).isEqualTo(new CsvBatchProperties(250));
                });
    }

    @Test
    @DisplayName("an absent csv.file.batch.size stops start-up naming the key")
    void anAbsentBatchSizeStopsStartUp() {
        // no shipped files: the key is absent
        new ApplicationContextRunner()
                .withUserConfiguration(Config.class)
                .run(context -> {
                    assertThat(context).hasFailed();
                    assertThat(context.getStartupFailure()).rootCause()
                            .isInstanceOf(BindValidationException.class)
                            .hasMessageContaining("csv.file.batch.size");
                });
    }

    @Test
    @DisplayName("csv.file.batch.size 0 stops start-up naming the key")
    void aBatchSizeOfZeroStopsStartUp() {
        SettingsRunner.withFiles()
                .withPropertyValues("csv.file.batch.size=0")
                .withUserConfiguration(Config.class)
                .run(context -> {
                    assertThat(context).hasFailed();
                    assertThat(context.getStartupFailure()).rootCause()
                            .isInstanceOf(BindValidationException.class)
                            .hasMessageContaining("csv.file.batch.size");
                });
    }

    @EnableConfigurationProperties(CsvBatchProperties.class)
    static class Config {
    }
}
