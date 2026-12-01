package com.eadx.bol.odptokafka.app.controller.response;

import com.eadx.bol.odptokafka.adapter.dto.odp.sap.TableDescription;

/**
 * One SAP table found by a search, as the REST API answers it.
 *
 * @param name        the table's name
 * @param description the table's description in SAP
 */
public record TableResponse(String name, String description) {

    /**
     * Copies the connector's description of a table.
     *
     * @param description the table as the ODP connector describes it
     * @return the response with the same fields
     */
    public static TableResponse from(TableDescription description) {
        return new TableResponse(description.getName(), description.getDescription());
    }
}
