package com.eadx.bol.odptokafka.adapter.dto.odp.sap;

/**
 * The outcome SAP reports after it was asked to create the CDS view of a table, read from the message text the
 * view-creation RFC returns.
 */
public enum ViewCreationStatus {
    CREATED, UPDATED, NOT_MODIFIED;

    /**
     * Maps the message of the view-creation RFC to its outcome; the text must match exactly, case included.
     *
     * @param message the trimmed message SAP returned
     * @return {@code CREATED}, {@code UPDATED} or {@code NOT_MODIFIED}; {@code null} for any other text, which
     *         {@code OdpConnectorImpl} then throws as the error message
     * @throws NullPointerException if {@code message} is {@code null}
     */
    public static ViewCreationStatus fromMessage(String message) {
        return switch (message) {
            case "View Created Successfully" -> CREATED;
            case "View Updated Successfully" -> UPDATED;
            case "No Change in Source Object" -> NOT_MODIFIED;
            default -> null;
        };
    }
}
