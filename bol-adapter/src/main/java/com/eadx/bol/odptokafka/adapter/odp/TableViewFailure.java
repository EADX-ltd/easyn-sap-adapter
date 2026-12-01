package com.eadx.bol.odptokafka.adapter.odp;

/**
 * A table whose view lookup failed while listing the views of every table.
 *
 * @param tableName the SAP table whose call failed
 * @param error     the exception the table's call ended with, as {@link OdpConnector#getViewNameAndDescription(String)}
 *                  threw it
 */
public record TableViewFailure(String tableName, RuntimeException error) {
}
