package com.eadx.bol.odptokafka.adapter.service.base;

import com.eadx.bol.odptokafka.adapter.kafka.producer.base.KafkaProducer;
import com.eadx.bol.odptokafka.common.kafka.RecordFlag;
import org.springframework.kafka.support.SendResult;

import java.util.ArrayList;
import java.util.EnumSet;
import java.util.List;
import java.util.concurrent.CompletableFuture;

/**
 * Sends the DTOs of one load to the table's {@link KafkaProducer} in batches: each DTO is buffered with its header set
 * ({@link RecordFlag#DELETED} for a deleted row), a full batch is sent and awaited, and {@link #finish()} sends
 * the rest and returns how many DTOs the load produced. Built per load, so a batch size or load id changed between
 * loads takes effect at the next one; not thread-safe.
 *
 * @param <KEY>  the Kafka key type of the table
 * @param <DTO>  the table's DTO type
 * @param <AVRO> the table's Avro record type
 */
final class KafkaBatchSender<KEY, DTO, AVRO> {

    private final KafkaProducer<KEY, AVRO, DTO> producer;
    private final int batchSize;
    private final Long loadId;
    private final List<DTO> dtoBatch;
    private final List<EnumSet<RecordFlag>> headerSets;
    private long count;

    /**
     * @param producer  the table's producer
     * @param batchSize the number of DTOs sent together
     * @param loadId    the load id every record of this load carries; may be {@code null}
     */
    KafkaBatchSender(KafkaProducer<KEY, AVRO, DTO> producer, int batchSize, Long loadId) {
        this.producer = producer;
        this.batchSize = batchSize;
        this.loadId = loadId;
        this.dtoBatch = new ArrayList<>(batchSize);
        this.headerSets = new ArrayList<>(batchSize);
    }

    /** Buffers one DTO, marked deleted when {@code deleted}; sends the batch once it holds the batch size. */
    void add(DTO dto, boolean deleted) {
        EnumSet<RecordFlag> headers = EnumSet.noneOf(RecordFlag.class);
        if (deleted) {
            headers.add(RecordFlag.DELETED);
        }
        dtoBatch.add(dto);
        headerSets.add(headers);
        count++;
        if (dtoBatch.size() == batchSize) {
            flush();
        }
    }

    /** Sends what is still buffered and returns the number of DTOs added during this load. */
    long finish() {
        if (!dtoBatch.isEmpty()) {
            flush();
        }
        return count;
    }

    private void flush() {
        List<CompletableFuture<SendResult<KEY, AVRO>>> futures = producer.sendBatch(dtoBatch, headerSets, loadId);
        CompletableFuture.allOf(futures.toArray(new CompletableFuture<?>[0])).join();

        dtoBatch.clear();
        headerSets.clear();
    }
}
