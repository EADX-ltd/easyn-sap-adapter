package com.eadx.bol.odptokafka.adapter.table;

import com.eadx.bol.odptokafka.adapter.kafka.producer.base.KafkaProducer;
import com.eadx.bol.odptokafka.adapter.service.base.OdpService;

import java.util.Optional;

/**
 * The beans of one SAP table, as the {@link TableCatalog} groups them. A role or slice that runs only some of a
 * table's beans (a producer without its ODP service, for one) answers the missing ones as empty.
 *
 * @param name      the table name as the view class carries it, normalised by {@link TableCatalog#normalise(String)}
 * @param service   the table's ODP service
 * @param producer  the table's Kafka producer
 */
public record SapTable(
        String name,
        Optional<OdpService<String, ?, ?>> service,
        Optional<KafkaProducer<String, ?, ?>> producer) {

    /**
     * A table of the given beans.
     *
     * @param name     the normalised table name
     * @param service  the table's ODP service, {@code null} when the role runs none
     * @param producer the table's Kafka producer, {@code null} when the role runs none
     * @return the table with every bean present that was given
     */
    static SapTable of(String name, OdpService<String, ?, ?> service, KafkaProducer<String, ?, ?> producer) {
        return new SapTable(name,
                Optional.ofNullable(service),
                Optional.ofNullable(producer));
    }
}
