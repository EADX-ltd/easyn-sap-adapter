package com.eadx.bol.odptokafka.app.config;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.boot.autoconfigure.kafka.KafkaProperties;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * {@link AppKafkaContext} starts its Kafka slice context once and serves every later read from it, so the test
 * classes that read the slice do not pay a context boot per read.
 */
class AppKafkaContextTest {

    @Test
    @DisplayName("the Kafka slice context is booted at most once across repeated reads")
    void repeatedReadsReuseTheStartedContext() {
        AppKafkaContext.inContext(ctx -> ctx.getBean(KafkaProperties.class));
        int before = AppKafkaContext.boots();

        AppKafkaContext.inContext(ctx -> ctx.getBean(KafkaProperties.class));
        AppKafkaContext.inContext(ctx -> ctx.getBean(KafkaProperties.class));

        assertThat(AppKafkaContext.boots() - before)
                .as("slice context boots caused by two further reads")
                .isZero();
    }
}
