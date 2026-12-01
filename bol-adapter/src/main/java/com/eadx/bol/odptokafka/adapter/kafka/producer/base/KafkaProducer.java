package com.eadx.bol.odptokafka.adapter.kafka.producer.base;

import com.eadx.bol.odptokafka.adapter.common.ViewAware;
import com.eadx.bol.odptokafka.adapter.table.TableDefinition;
import com.eadx.bol.odptokafka.common.kafka.RecordFlag;
import org.springframework.kafka.support.SendResult;

import java.util.EnumSet;
import java.util.List;
import java.util.concurrent.CompletableFuture;

/**
 * Sends one table's records to its Avro topic; each table has one implementation on top of
 * {@link BaseKafkaProducer}. Sends do not wait for the broker: the caller joins the returned futures.
 *
 * @param <KEY>  the record key type
 * @param <AVRO> the Avro record type of the table
 * @param <DTO>  the DTO type of the table
 */
public interface KafkaProducer<KEY, AVRO, DTO> extends ViewAware {
    /**
     * Converts each DTO to Avro and sends it to the table's topic, keyed by the table's key extractor.
     *
     * @param dto     the records, in send order
     * @param headers the flags of each record, by index; a {@code null} list, a missing index or an empty set sends
     *                no flags header
     * @param loadId  the load id written as a header on every record; {@code null} writes none
     * @return one future per record, in order; a failed send completes its future with a
     *         {@code CompletionException} whose message names topic and key
     */
    List<CompletableFuture<SendResult<KEY, AVRO>>> sendBatch(List<DTO> dto, List<EnumSet<RecordFlag>> headers, Long loadId);

    /**
     * Sends one Avro record under the given key to the table's topic, with neither flags nor load-id header.
     *
     * @param key  the record key
     * @param avro the record
     * @return the future of the send; a failed send completes it with a {@code CompletionException} whose message
     *         names topic and key
     */
    CompletableFuture<SendResult<KEY, AVRO>> sendAvro(KEY key, AVRO avro);

    /**
     * The definition of the table this producer sends: its names, classes, source system and table type.
     *
     * @return the definition the producer was built with
     */
    TableDefinition getDefinition();

}
