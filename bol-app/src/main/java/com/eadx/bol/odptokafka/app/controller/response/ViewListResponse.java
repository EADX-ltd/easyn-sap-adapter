package com.eadx.bol.odptokafka.app.controller.response;

import com.eadx.bol.odptokafka.adapter.odp.ViewListing;

import java.util.List;

/**
 * The list of all SAP views as the REST API answers it: the views of the tables whose SAP call answered and one
 * failure per table whose call failed.
 *
 * @param views    the views of the tables that answered, in the order of the table catalog
 * @param failures one entry per table whose call failed, in the same order
 */
public record ViewListResponse(List<ViewResponse> views, List<ViewFailureResponse> failures) {

    /**
     * Copies the connector's listing.
     *
     * @param listing the views and failures as the ODP connector collected them
     * @return the response with the same views and failures
     */
    public static ViewListResponse from(ViewListing listing) {
        return new ViewListResponse(listing.views().stream().map(ViewResponse::from).toList(),
                listing.failures().stream().map(ViewFailureResponse::from).toList());
    }
}
