package com.eadx.bol.odptokafka.common.metrics;

import static org.junit.jupiter.api.Assertions.assertEquals;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

/**
 * The {@code table} tag of the bol meters: the SAP table name with the compatibility-view prefix {@code NSDM_V_}
 * removed, and {@code "unknown"} when there is no name.
 */
class MeterTagsTest {

    @Test
    @DisplayName("an NSDM_V_ table is tagged without the prefix")
    void prefixedTableLosesPrefix() {
        assertEquals("MSEG", MeterTags.table("NSDM_V_MSEG"), "table tag of NSDM_V_MSEG");
    }

    @Test
    @DisplayName("a table without the prefix keeps its name")
    void unprefixedTableKeepsName() {
        assertEquals("MCHB", MeterTags.table("MCHB"), "table tag of MCHB");
    }

    @Test
    @DisplayName("a table without a name is tagged unknown")
    void missingNameIsUnknown() {
        assertEquals("unknown", MeterTags.table(null), "table tag of a missing name");
        assertEquals("unknown", MeterTags.UNKNOWN_TABLE, "the shared unknown constant");
    }
}
