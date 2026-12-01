package com.eadx.bol.odptokafka.app.controller;

import com.eadx.bol.odptokafka.adapter.kafka.producer.base.KafkaProducer;
import com.eadx.bol.odptokafka.adapter.service.base.OdpService;
import com.eadx.bol.odptokafka.adapter.table.TableCatalog;
import com.eadx.bol.odptokafka.app.error.http.BolHttpException;

/**
 * The one table lookup the ODP controllers share: finds the service or the producer of the table a request
 * names, by any spelling of its name, and answers 400 {@code Invalid view name} when the role serves no such
 * table.
 */
public final class TableLookup {

    private TableLookup() {
    }

    /**
     * Finds the ODP service of a table.
     *
     * @param tables    the role's tables
     * @param tableName the table name from the request
     * @return the table's ODP service
     * @throws BolHttpException 400 when no ODP service serves the table
     */
    public static OdpService<String, ?, ?> service(TableCatalog tables, String tableName) {
        return tables.service(tableName)
                .orElseThrow(() -> BolHttpException.badRequest("Invalid view name: " + tableName));
    }

    /**
     * Finds the Kafka producer of a table.
     *
     * @param tables    the role's tables
     * @param tableName the table name from the request
     * @return the table's Kafka producer
     * @throws BolHttpException 400 when no producer serves the table
     */
    static KafkaProducer<String, ?, ?> producer(TableCatalog tables, String tableName) {
        return tables.producer(tableName)
                .orElseThrow(() -> BolHttpException.badRequest("Invalid view name: " + tableName));
    }
}
