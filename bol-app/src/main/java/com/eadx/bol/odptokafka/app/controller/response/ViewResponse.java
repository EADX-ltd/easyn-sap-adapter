package com.eadx.bol.odptokafka.app.controller.response;

import com.eadx.bol.odptokafka.adapter.dto.odp.sap.ViewDescription;

/**
 * One SAP view as the REST API answers it.
 *
 * @param view        the name of the SAP view
 * @param abapView    the name of the ABAP view behind it
 * @param tableName   the table the view reads
 * @param description the view's description in SAP
 */
public record ViewResponse(String view, String abapView, String tableName, String description) {

    /**
     * Copies the connector's description of a view.
     *
     * @param description the view as the ODP connector describes it
     * @return the response with the same fields
     */
    public static ViewResponse from(ViewDescription description) {
        return new ViewResponse(description.getView(), description.getAbapView(),
                description.getTableName(), description.getDescription());
    }
}
