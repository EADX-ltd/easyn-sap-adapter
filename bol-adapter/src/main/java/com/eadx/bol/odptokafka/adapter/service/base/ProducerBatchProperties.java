package com.eadx.bol.odptokafka.adapter.service.base;

import jakarta.validation.constraints.Positive;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.validation.annotation.Validated;

/**
 * The producer batch setting under the prefix {@code kafka.producer.batch}: how many records a delta or full load
 * sends to Kafka at a time.
 *
 * @param size the records per Kafka send, from {@code kafka.producer.batch.size}; absent or not greater than 0 stops
 *             start-up with a binding error naming the key
 */
@Validated
@ConfigurationProperties("kafka.producer.batch")
public record ProducerBatchProperties(
        @Positive(message = "kafka.producer.batch.size must be greater than 0") int size) {
}
