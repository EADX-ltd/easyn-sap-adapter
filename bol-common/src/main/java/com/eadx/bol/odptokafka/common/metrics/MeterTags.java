package com.eadx.bol.odptokafka.common.metrics;

/**
 * The value of the {@code table} tag on every bol meter that carries one ({@code bol.load.*},
 * {@code bol.send.failures} and any other per-table meter): the SAP table name with the compatibility-view prefix
 * {@code NSDM_V_} removed, and {@link #UNKNOWN_TABLE} when there is no name. Not instantiable.
 */
public final class MeterTags {

    /** The {@code table} tag value of a meter whose table has no name. */
    public static final String UNKNOWN_TABLE = "unknown";

    private static final String NSDM_PREFIX = "NSDM_V_";

    private MeterTags() {
    }

    /**
     * The {@code table} tag value of a SAP table.
     *
     * @param sapTableName the SAP table name, with or without the {@code NSDM_V_} prefix; may be {@code null}
     * @return the SAP table name with the compatibility-view prefix {@code NSDM_V_} removed; {@link #UNKNOWN_TABLE}
     *         when the name is {@code null}
     */
    public static String table(String sapTableName) {
        if (sapTableName == null) {
            return UNKNOWN_TABLE;
        }
        return sapTableName.replace(NSDM_PREFIX, "");
    }
}
