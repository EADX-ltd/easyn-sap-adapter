package com.eadx.bol.odptokafka.app.controller.response;

/**
 * The JSON body of the record-count endpoint, written as {@code {"recordCount":<n>}}.
 *
 * @param recordCount the number of records the SAP view holds for the request
 */
public record RecordCountResponse(Long recordCount) {
}
