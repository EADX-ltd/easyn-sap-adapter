package com.eadx.bol.odptokafka.app.controller.response;

import com.eadx.bol.odptokafka.adapter.dto.odp.sap.ViewCreationDescription;

/**
 * The outcome of creating a SAP view, as the REST API answers it.
 *
 * @param view               the name of the SAP view
 * @param tableName          the table the view reads
 * @param description        the message SAP answered the creation with, followed by the table name
 * @param viewCreationStatus {@code CREATED}, {@code UPDATED} or {@code NOT_MODIFIED}
 */
public record ViewCreationResponse(String view, String tableName, String description, String viewCreationStatus) {

    /**
     * Copies the connector's outcome of a view creation; the status becomes the name of its constant.
     *
     * @param description the outcome as the ODP connector describes it, or {@code null}
     * @return the response with the same fields, or {@code null} when {@code description} is {@code null}
     */
    public static ViewCreationResponse from(ViewCreationDescription description) {
        if (description == null) {
            return null;
        }
        return new ViewCreationResponse(description.getView(), description.getTableName(),
                description.getDescription(),
                description.getViewCreationStatus() == null ? null : description.getViewCreationStatus().name());
    }
}
