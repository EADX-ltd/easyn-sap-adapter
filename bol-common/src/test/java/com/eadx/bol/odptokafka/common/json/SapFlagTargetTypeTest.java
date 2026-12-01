package com.eadx.bol.odptokafka.common.json;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.eadx.bol.odptokafka.common.configuration.CommonComponentsConfig;
import com.fasterxml.jackson.databind.exc.InvalidFormatException;
import com.fasterxml.jackson.dataformat.csv.CsvSchema;
import java.io.IOException;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

/**
 * A SAP flag read through the shared SAP mapper and the CSV mapper, by target type: a blank (or a JSON
 * {@code null}) is {@code false} in a primitive {@code boolean} and {@code null} in a {@link Boolean}; an
 * invalid value into a primitive still fails naming field and value. The expected values are stated here.
 */
class SapFlagTargetTypeTest {

    private static final String BLANK_FLAG_CSV = "flag,name\n,a\n";

    public static class PrimitiveFlagRow {
        public boolean flag;
        public String name;
    }

    public static class MarkRow {
        public boolean deletionMark;
    }

    public static class BoxedFlagRow {
        public Boolean flag;
        public String name;
    }

    private static <T> T readCsv(Class<T> type) throws IOException {
        return new CommonComponentsConfig().sapCsvMapper().readerFor(type)
                .with(CsvSchema.emptySchema().withHeader()).readValue(BLANK_FLAG_CSV);
    }

    @Test
    @DisplayName("L1-06 a blank SAP flag into a primitive boolean through the SAP mapper is false")
    void blankIntoPrimitiveThroughSapMapperIsFalse() throws IOException {
        PrimitiveFlagRow row = new CommonComponentsConfig().sapObjectMapper()
                .readValue("{\"flag\":\"\"}", PrimitiveFlagRow.class);

        assertFalse(row.flag, "flag flag primitive SAP mapper");
    }

    @Test
    @DisplayName("L1-06 a blank SAP flag into a Boolean through the SAP mapper is null")
    void blankIntoBoxedThroughSapMapperIsNull() throws IOException {
        BoxedFlagRow row = new CommonComponentsConfig().sapObjectMapper()
                .readValue("{\"flag\":\"\"}", BoxedFlagRow.class);

        assertNull(row.flag, "flag flag Boolean SAP mapper");
    }

    @Test
    @DisplayName("L1-06 a blank SAP flag into a primitive boolean through the CSV mapper is false")
    void blankIntoPrimitiveThroughCsvMapperIsFalse() throws IOException {
        PrimitiveFlagRow row = readCsv(PrimitiveFlagRow.class);

        assertAll(
                () -> assertFalse(row.flag, "flag flag primitive CSV mapper"),
                () -> assertEquals("a", row.name, "flag name primitive CSV mapper"));
    }

    @Test
    @DisplayName("L1-06 a blank SAP flag into a Boolean through the CSV mapper is null")
    void blankIntoBoxedThroughCsvMapperIsNull() throws IOException {
        BoxedFlagRow row = readCsv(BoxedFlagRow.class);

        assertAll(
                () -> assertNull(row.flag, "flag flag Boolean CSV mapper"),
                () -> assertEquals("a", row.name, "flag name Boolean CSV mapper"));
    }

    @Test
    @DisplayName("L1-06 a JSON null into a primitive boolean through the SAP mapper is false")
    void nullIntoPrimitiveThroughSapMapperIsFalse() throws IOException {
        PrimitiveFlagRow row = new CommonComponentsConfig().sapObjectMapper()
                .readValue("{\"flag\":null}", PrimitiveFlagRow.class);

        assertFalse(row.flag, "flag flag primitive SAP mapper");
    }

    @Test
    @DisplayName("L1-06 an invalid SAP flag into a primitive boolean fails naming field and value")
    void invalidIntoPrimitiveFailsNamingFieldAndValue() {
        InvalidFormatException e = assertThrows(InvalidFormatException.class,
                () -> new CommonComponentsConfig().sapObjectMapper()
                        .readValue("{\"deletionMark\":\"Y\"}", MarkRow.class),
                "flag flag primitive SAP mapper");

        assertAll(
                () -> assertTrue(e.getOriginalMessage().contains("deletionMark"),
                        "flag deletionMark primitive SAP mapper"),
                () -> assertTrue(e.getMessage().contains("'Y'"), "flag flag primitive SAP mapper"));
    }
}
