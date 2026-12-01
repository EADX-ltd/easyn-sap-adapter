package com.eadx.bol.odptokafka.adapter.common;

/**
 * A bean that serves one table: {@code KafkaProducer} and {@code OdpService} extend it, and the table catalog
 * indexes their beans by {@link #getSapTableName()}.
 */
public interface ViewAware {

    /**
     * The SAP table this bean serves, spelled as its view class carries it (an {@code NSDM_V_} table keeps its
     * prefix, unlike the service's table name, which drops it); the table catalog keys the bean by this name.
     *
     * @return the table name of the bean's view class
     */
    String getSapTableName();
}
