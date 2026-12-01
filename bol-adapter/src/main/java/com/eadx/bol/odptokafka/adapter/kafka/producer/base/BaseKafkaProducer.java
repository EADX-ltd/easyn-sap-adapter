package com.eadx.bol.odptokafka.adapter.kafka.producer.base;


import com.eadx.bol.odptokafka.common.exception.BolRuntimeException;
import com.eadx.bol.odptokafka.adapter.mapper.base.AvroDtoMapper;
import com.eadx.bol.odptokafka.adapter.table.TableDefinition;
import com.eadx.bol.odptokafka.common.kafka.RecordFlag;
import com.eadx.bol.odptokafka.common.kafka.TableTopicHeaders;
import com.eadx.bol.odptokafka.common.metrics.MeterTags;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.micrometer.core.instrument.Metrics;
import lombok.RequiredArgsConstructor;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;

import java.util.ArrayList;
import java.util.EnumSet;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.function.Function;

/**
 * The producer every per-table producer extends: it converts DTOs with the table's mapper, keys each
 * record with the key extractor and sends it through the {@link KafkaTemplate} to the topic of the table's view
 * class type. A record carries a flags header when it has flags and a load-id header when a load id is given. A
 * failed send increments the Micrometer counter {@code bol.send.failures} (tag {@code table}) and completes the
 * future with a {@code CompletionException} wrapping a {@link BolRuntimeException}; it is not logged here.
 *
 * @param <KEY>  the record key type
 * @param <DTO>  the DTO type of the table
 * @param <AVRO> the Avro record type of the table
 */
@RequiredArgsConstructor
public abstract class BaseKafkaProducer<KEY, DTO, AVRO> implements KafkaProducer<KEY, AVRO, DTO> {

    /** Counter of sends the broker failed, tagged with the producer's table. */
    private static final String SEND_FAILURES = "bol.send.failures";

    protected final KafkaTemplate<KEY, AVRO> kafkaTemplate;

    protected final Function<AVRO, KEY> keyExtractor;

    protected final AvroDtoMapper<AVRO, DTO> mapper;

    protected final Class<DTO> clazz;

    protected final Class<AVRO> avroClass;

    protected final ObjectMapper objectMapper;

    protected final TableDefinition viewClassType;

    @Override
    public List<CompletableFuture<SendResult<KEY, AVRO>>> sendBatch(List<DTO> dto, List<EnumSet<RecordFlag>> headers, Long loadId) {
        List<CompletableFuture<SendResult<KEY, AVRO>>> futures = new ArrayList<>(dto.size());
        for (int i = 0; i < dto.size(); i++) {
            EnumSet<RecordFlag> flags = headers != null && i < headers.size()
                    ? headers.get(i)
                    : EnumSet.noneOf(RecordFlag.class);
            AVRO avro = mapper.dtoToAvro(dto.get(i));
            futures.add(send(keyExtractor.apply(avro), avro, flags, loadId));
        }
        return futures;
    }

    @Override
    public CompletableFuture<SendResult<KEY, AVRO>> sendAvro(KEY key, AVRO avro) {
        return send(key, avro, null, null);
    }

    /**
     * {@inheritDoc}
     *
     * @return the definition passed to the constructor
     */
    @Override
    public TableDefinition getDefinition() {
        return viewClassType;
    }

    /**
     * {@inheritDoc}
     *
     * @return the table name as the view class carries it; an {@code NSDM_V_} table keeps its prefix
     */
    @Override
    public String getSapTableName() {
        return viewClassType.getTableName();
    }

    /**
     * The one record builder: every record carries the headers from {@link TableTopicHeaders#of} (none when there are
     * no flags and no load id) and goes through {@link KafkaTemplate#send(ProducerRecord)}.
     */
    private CompletableFuture<SendResult<KEY, AVRO>> send(KEY key, AVRO avro, EnumSet<RecordFlag> flags, Long loadId) {
        ProducerRecord<KEY, AVRO> record = new ProducerRecord<>(
                viewClassType.getTopicName(),
                null,
                null,
                key,
                avro,
                TableTopicHeaders.of(flags, loadId)
        );
        return processError(kafkaTemplate.send(record), record.topic(), record.key());
    }

    /**
     * Counts a failed send in {@code bol.send.failures} of Micrometer's global registry, tag {@code table} in the
     * SAP table name with the compatibility-view prefix {@code NSDM_V_} removed ({@link MeterTags#table}), and
     * rethrows it wrapped, so callers joining the future see the failure. The message names the record's topic and
     * key, on the {@code CompletionException} and on its cause, so the caller logs them whichever of the two it reports.
     */
    private <T> CompletableFuture<T> processError(CompletableFuture<T> future, String topic, KEY key) {
        return future.exceptionally(ex -> {
            // Not logged here: the caller that handles the failed future reports it.
            // a view without a table name still counts, so counting never hides the send failure
            String table = MeterTags.table(viewClassType.getTableName());
            Metrics.counter(SEND_FAILURES, "table", table).increment();
            String message = "Send to topic " + topic + " of key " + key + " failed: " + ex.getMessage();
            // Wrap the exception in a CompletionException so callers can detect failure
            throw new java.util.concurrent.CompletionException(message, new BolRuntimeException(message, ex));
        });
    }
}
