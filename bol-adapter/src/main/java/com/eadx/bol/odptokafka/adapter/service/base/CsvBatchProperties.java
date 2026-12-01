package com.eadx.bol.odptokafka.adapter.service.base;

import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Positive;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.validation.annotation.Validated;

/**
 * The CSV batch setting under the prefix {@code csv.file.batch}: how many rows a CSV export or import handles at a
 * time.
 *
 * @param size the rows per CSV batch, from {@code csv.file.batch.size}; absent or not greater than 0 stops start-up
 *             with a binding error naming the key
 */
@Validated
@ConfigurationProperties("csv.file.batch")
public record CsvBatchProperties(
        @NotNull(message = "csv.file.batch.size is required")
        @Positive(message = "csv.file.batch.size must be greater than 0") Integer size) {
}
