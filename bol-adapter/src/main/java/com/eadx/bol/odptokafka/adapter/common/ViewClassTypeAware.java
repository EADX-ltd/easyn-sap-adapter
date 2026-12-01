package com.eadx.bol.odptokafka.adapter.common;

/**
 * The names and the record class of one table of the table list, CSV views included; producers and services read
 * their topic, view and table from it.
 */
public interface ViewClassTypeAware {
    /**
     * The SAP table name, {@code NSDM_V_} prefix included (the service's table name drops it); for a CSV view, its
     * class name. The producer tags its send-failure metric with it.
     *
     * @return the table name
     */
    String getTableName();

    /**
     * The Avro topic the table's records are sent to; {@code BaseKafkaProducer} addresses every record to it.
     *
     * @return the topic name
     */
    String getTopicName();

    /**
     * The SAP view the table is extracted through, as the table's XSD names it; for a CSV view, its class name.
     *
     * @return the view name
     */
    String getViewName();

    /**
     * The DTO class of the table's records (not the Avro class).
     *
     * @return the DTO class
     */
    Class<?> getClassType();
}
