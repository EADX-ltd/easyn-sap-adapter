package com.eadx.bol.odptokafka.adapter.service.base;

import com.eadx.bol.odptokafka.adapter.odp.OdpConnector;

/**
 * Test access to the package-private {@link SapRecordCount}: a REST slice test whose table service is a double lets
 * the service's record count run through the real record count and connector, so a SAP error reaches the controller
 * the way it does in production.
 */
public final class RecordCountChain {

    private RecordCountChain() {
    }

    /**
     * Counts all records of a table through a real {@link SapRecordCount} over the given connector.
     *
     * @param connector the connector the record count calls
     * @param table     the SAP table name
     * @return the record count the connector answers
     */
    public static Long countAll(OdpConnector connector, String table) {
        return new SapRecordCount(connector, table, Object.class).countAll();
    }
}
