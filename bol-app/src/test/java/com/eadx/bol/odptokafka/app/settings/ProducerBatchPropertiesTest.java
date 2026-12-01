package com.eadx.bol.odptokafka.app.settings;

import static org.assertj.core.api.Assertions.assertThat;

import com.eadx.bol.odptokafka.adapter.service.base.ProducerBatchProperties;
import java.util.Map;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.boot.context.properties.bind.validation.BindValidationException;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;

/**
 * {@link ProducerBatchProperties} binds {@code kafka.producer.batch.size}, from the default of
 * {@code generated.properties} of bol-adapter and from the environment name of the README settings table, and
 * refuses an absent or zero value with a binding error that names the key.
 */
class ProducerBatchPropertiesTest {

    @Test
    @DisplayName("binds the default of generated.properties")
    void bindsTheDefault() {
        SettingsRunner.withFiles()
                .withUserConfiguration(Config.class)
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    // README row: kafka.producer.batch.size 500
                    assertThat(context.getBean(ProducerBatchProperties.class))
                            .isEqualTo(new ProducerBatchProperties(500));
                });
    }

    @Test
    @DisplayName("binds the README env name")
    void bindsTheReadmeEnvName() {
        SettingsRunner.withEnv(Map.of("KAFKA_PRODUCER_BATCH_SIZE", "42"))
                .withUserConfiguration(Config.class)
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    assertThat(context.getBean(ProducerBatchProperties.class))
                            .isEqualTo(new ProducerBatchProperties(42));
                });
    }

    @Test
    @DisplayName("an absent kafka.producer.batch.size stops start-up naming the key")
    void anAbsentBatchSizeStopsStartUp() {
        // no shipped files: the key is absent
        new ApplicationContextRunner()
                .withUserConfiguration(Config.class)
                .run(context -> {
                    assertThat(context).hasFailed();
                    assertThat(context.getStartupFailure()).rootCause()
                            .isInstanceOf(BindValidationException.class)
                            .hasMessageContaining("kafka.producer.batch.size");
                });
    }

    @Test
    @DisplayName("kafka.producer.batch.size 0 stops start-up naming the key")
    void aBatchSizeOfZeroStopsStartUp() {
        SettingsRunner.withFiles()
                .withPropertyValues("kafka.producer.batch.size=0")
                .withUserConfiguration(Config.class)
                .run(context -> {
                    assertThat(context).hasFailed();
                    assertThat(context.getStartupFailure()).rootCause()
                            .isInstanceOf(BindValidationException.class)
                            .hasMessageContaining("kafka.producer.batch.size");
                });
    }

    @EnableConfigurationProperties(ProducerBatchProperties.class)
    static class Config {
    }
}
