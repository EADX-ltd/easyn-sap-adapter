package com.eadx.bol.odptokafka.common.json;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.eadx.bol.odptokafka.common.configuration.CommonComponentsConfig;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.core.JsonFactory;
import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.exc.InvalidFormatException;
import java.io.IOException;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeParseException;
import java.util.Map;
import java.util.stream.Stream;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * The SAP value deserializers on a normal value, a blank, the SAP zero date and edge times. The
 * expected values are stated here; {@code 24:00:00} follows the java.time SMART resolver rule
 * (24:00 is midnight of the next day). {@code NULL} in a row stands for an expected null.
 */
class SapDeserializersTest {

    private static JsonParser parserOver(String text) throws IOException {
        JsonParser parser = new JsonFactory().createParser(new ObjectMapper().writeValueAsString(text));
        parser.nextToken();
        return parser;
    }

    @ParameterizedTest(name = "L1-06 instant ''{0}''")
    @DisplayName("L1-06 instant")
    @CsvSource(nullValues = "NULL", ignoreLeadingAndTrailingWhitespace = false, quoteCharacter = '"', value = {
            "2024-01-31T12:30:00Z,2024-01-31T12:30:00Z",
            "20240131123000,2024-01-31T12:30:00Z",
            "'2024-01-31 12:30:00',2024-01-31T12:30:00Z",
            "\"  \",NULL",
            "00000000000000,NULL"
    })
    void instant(String text, Instant expected) throws IOException {
        assertEquals(expected, new CustomInstantDeserializer().deserialize(parserOver(text), null));
    }

    @ParameterizedTest(name = "L1-06 date ''{0}''")
    @DisplayName("L1-06 date")
    @CsvSource(nullValues = "NULL", ignoreLeadingAndTrailingWhitespace = false, value = {
            "2024-01-31,2024-01-31",
            "20240131,2024-01-31",
            "99991231,9999-12-31",
            "'',NULL",
            "'  ',NULL",
            "00000000,NULL"
    })
    void date(String text, LocalDate expected) throws IOException {
        assertEquals(expected, new CustomLocalDateDeserializer().deserialize(parserOver(text), null));
    }

    @ParameterizedTest(name = "L1-06 date-time ''{0}''")
    @DisplayName("L1-06 date-time")
    @CsvSource(nullValues = "NULL", ignoreLeadingAndTrailingWhitespace = false, value = {
            "20240131123000,2024-01-31T12:30",
            "2024-01-31 12:30:00,2024-01-31T12:30",
            "20241231235959,2024-12-31T23:59:59",
            "20241231240000,2025-01-01T00:00",
            "'  ',NULL",
            "00000000000000,NULL"
    })
    void dateTime(String text, LocalDateTime expected) throws IOException {
        assertEquals(expected, new CustomLocalDateTimeDeserializer().deserialize(parserOver(text), null));
    }

    @ParameterizedTest(name = "malformed ''{0}''")
    @DisplayName("malformed date text fails")
    @ValueSource(strings = {"not a date", "2024-13-45", "31/02/2024 99:00:00", "31.01.2024"})
    void malformedTextFails(String text) {
        assertAll(
                () -> assertThrows(InvalidFormatException.class,
                        () -> new CustomInstantDeserializer().deserialize(parserOver(text), null),
                        "Instant deserializer must reject malformed text"),
                () -> assertThrows(InvalidFormatException.class,
                        () -> new CustomLocalDateTimeDeserializer().deserialize(parserOver(text), null),
                        "LocalDateTime deserializer must reject malformed text"),
                () -> assertThrows(InvalidFormatException.class,
                        () -> new CustomLocalDateDeserializer().deserialize(parserOver(text), null),
                        "LocalDate deserializer must reject malformed text"));
    }

    @Test
    @DisplayName("SAP zero date gives null")
    void sapZeroDateGivesNull() {
        assertAll(
                () -> assertNull(new CustomLocalDateDeserializer().deserialize(parserOver("00000000"), null),
                        "date, compact zero date"),
                () -> assertNull(new CustomLocalDateDeserializer().deserialize(parserOver("0000-00-00"), null),
                        "date, dashed zero date"),
                () -> assertNull(new CustomLocalDateTimeDeserializer().deserialize(parserOver("00000000000000"), null),
                        "date-time, compact zero timestamp"),
                () -> assertNull(new CustomLocalDateTimeDeserializer()
                                .deserialize(parserOver("00000000000000.0000000"), null),
                        "date-time, zero timestamp with fraction"),
                () -> assertNull(new CustomInstantDeserializer().deserialize(parserOver("00000000000000"), null),
                        "instant, compact zero timestamp"),
                () -> assertNull(new CustomInstantDeserializer().deserialize(parserOver("00000000000000.0000000"), null),
                        "instant, zero timestamp with fraction"));
    }

    private static final String AMBIGUOUS = "03/04/2024 10:00:00";

    @Test
    @DisplayName("ambiguous date is not guessed by the SAP source")
    void ambiguousDateIsNotGuessedBySapSource() {
        String json = "\"" + AMBIGUOUS + "\"";
        InvalidFormatException sapDateTime = assertThrows(InvalidFormatException.class,
                () -> new CommonComponentsConfig().sapObjectMapper().readValue(json, LocalDateTime.class),
                "SAP mapper must reject the ambiguous date-time");
        assertAll(
                () -> assertInstanceOf(DateTimeParseException.class, sapDateTime.getCause(),
                        "the parse failure is the cause"),
                () -> assertThrows(InvalidFormatException.class,
                        () -> new CommonComponentsConfig().objectMapper().readValue(json, LocalDateTime.class),
                        "default mapper must reject the ambiguous date-time"),
                () -> assertThrows(InvalidFormatException.class,
                        () -> new CommonComponentsConfig().sapObjectMapper().readValue(json, Instant.class),
                        "SAP mapper must reject the ambiguous instant"),
                () -> assertThrows(InvalidFormatException.class,
                        () -> new CustomLocalDateDeserializer().deserialize(parserOver("03/04/2024"), null),
                        "SAP date deserializer must reject the ambiguous date"));
    }

    @Test
    @DisplayName("ambiguous date is read by the configured format")
    void ambiguousDateIsReadByConfiguredFormat() {
        DateTimeFormatter monthFirst = DateTimeFormatter.ofPattern("MM/dd/yyyy HH:mm:ss");
        DateTimeFormatter dayFirst = DateTimeFormatter.ofPattern("dd/MM/yyyy HH:mm:ss");
        assertAll(
                () -> assertEquals(LocalDateTime.of(2024, 3, 4, 10, 0),
                        new CustomLocalDateTimeDeserializer(monthFirst).deserialize(parserOver(AMBIGUOUS), null),
                        "month-first date-time"),
                () -> assertEquals(LocalDateTime.of(2024, 4, 3, 10, 0),
                        new CustomLocalDateTimeDeserializer(dayFirst).deserialize(parserOver(AMBIGUOUS), null),
                        "day-first date-time"),
                () -> assertEquals(Instant.parse("2024-03-04T10:00:00Z"),
                        new CustomInstantDeserializer(monthFirst).deserialize(parserOver(AMBIGUOUS), null),
                        "month-first instant"),
                () -> assertEquals(Instant.parse("2024-04-03T10:00:00Z"),
                        new CustomInstantDeserializer(dayFirst).deserialize(parserOver(AMBIGUOUS), null),
                        "day-first instant"),
                () -> assertEquals(LocalDate.of(2024, 3, 4),
                        new CustomLocalDateDeserializer(DateTimeFormatter.ofPattern("MM/dd/yyyy"))
                                .deserialize(parserOver("03/04/2024"), null),
                        "month-first date"));
    }

    @ParameterizedTest(name = "SAP format ''{0}''")
    @DisplayName("SAP format reads the year-first SAP renderings")
    @CsvSource({
            "2024-01-31 12:30:00.1234567,2024-01-31T12:30:00.123456700,2024-01-31T12:30:00.123456700Z",
            "20240131123000.123456789,2024-01-31T12:30:00.123456789,2024-01-31T12:30:00.123456789Z",
            "20240131123000.1234567,2024-01-31T12:30:00.123456700,2024-01-31T12:30:00.123456700Z"
    })
    void sapFormatReadsSapRenderings(String text, LocalDateTime dateTime, Instant instant) {
        assertAll(
                () -> assertEquals(dateTime, new CustomLocalDateTimeDeserializer().deserialize(parserOver(text), null),
                        "date-time"),
                () -> assertEquals(instant, new CustomInstantDeserializer().deserialize(parserOver(text), null),
                        "instant"));
    }

    @ParameterizedTest(name = "L1-06 time ''{0}''")
    @DisplayName("L1-06 time")
    @CsvSource(nullValues = "NULL", ignoreLeadingAndTrailingWhitespace = false, value = {
            "12:30:00,12:30",
            "123000,12:30",
            "235959,23:59:59",
            "000000,00:00",
            "240000,00:00",
            "'',NULL"
    })
    void time(String text, LocalTime expected) throws IOException {
        assertEquals(expected, new CustomLocalTimeDeserializer().deserialize(parserOver(text), null));
    }

    @ParameterizedTest(name = "time form ''{0}''")
    @DisplayName("time form")
    @CsvSource(ignoreLeadingAndTrailingWhitespace = false, value = {
            "12:30:45,12:30:45",
            "12:30,12:30",
            "'01:30:45 PM',13:30:45",
            "'01:30 PM',13:30",
            "123045,12:30:45",
            "12:30:45.123,12:30:45.123",
            "'01:30:45.123 PM',13:30:45.123",
            "'12:30:45 UTC',12:30:45",
            "'12:30:45 +01:00',12:30:45",
            "'00:30:45 PM',12:30:45",
            "'05 o''clock PM',17:00",
            "'12:30:45 +0100',12:30:45",
            "24:00:00,00:00"
    })
    void timeForms(String text, LocalTime expected) throws IOException {
        assertEquals(expected, new CustomLocalTimeDeserializer().deserialize(parserOver(text), null),
                "CustomLocalTimeDeserializer time form");
    }

    @ParameterizedTest(name = "time fraction ''{0}''")
    @DisplayName("time fraction of 1 to 9 digits")
    @MethodSource("fractionRows")
    void timeFractions(String text, LocalTime expected) throws IOException {
        assertEquals(expected, new CustomLocalTimeDeserializer().deserialize(parserOver(text), null),
                "CustomLocalTimeDeserializer time fraction");
    }

    static Stream<Arguments> fractionRows() {
        return Stream.of(
                Arguments.of("12:30:45.5", LocalTime.of(12, 30, 45, 500_000_000)),
                Arguments.of("12:30:45.12", LocalTime.of(12, 30, 45, 120_000_000)),
                Arguments.of("12:30:45.1234", LocalTime.of(12, 30, 45, 123_400_000)),
                Arguments.of("12:30:45.123456789", LocalTime.of(12, 30, 45, 123_456_789)));
    }

    @ParameterizedTest(name = "AM/PM time fraction ''{0}''")
    @DisplayName("AM/PM time fraction of 1 to 9 digits")
    @MethodSource("amPmFractionRows")
    void amPmTimeFractions(String text, LocalTime expected) throws IOException {
        assertEquals(expected, new CustomLocalTimeDeserializer().deserialize(parserOver(text), null),
                "CustomLocalTimeDeserializer AM/PM time fraction");
    }

    static Stream<Arguments> amPmFractionRows() {
        return Stream.of(
                Arguments.of("01:30:45.5 PM", LocalTime.of(13, 30, 45, 500_000_000)),
                Arguments.of("01:30:45.12 AM", LocalTime.of(1, 30, 45, 120_000_000)),
                Arguments.of("01:30:45.123456 PM", LocalTime.of(13, 30, 45, 123_456_000)),
                Arguments.of("11:59:59.123456789 PM", LocalTime.of(23, 59, 59, 123_456_789)));
    }

    @ParameterizedTest(name = "unparseable time ''{0}''")
    @DisplayName("unparseable time fails")
    @ValueSource(strings = {"25:61:00", "99:99", "not a time", "12:30:45.1234567890"})
    void unparseableTimeFails(String text) {
        InvalidFormatException e = assertThrows(InvalidFormatException.class,
                () -> new CustomLocalTimeDeserializer().deserialize(parserOver(text), null),
                "CustomLocalTimeDeserializer time");
        assertAll(
                () -> assertTrue(e.getMessage().contains(text),
                        "CustomLocalTimeDeserializer time: message lacks the text"),
                () -> assertEquals(LocalTime.class, e.getTargetType(),
                        "CustomLocalTimeDeserializer time: target type"));
    }

    @Test
    @DisplayName("blank time stays null")
    void blankTimeStaysNull() throws IOException {
        assertNull(new CustomLocalTimeDeserializer().deserialize(parserOver("  "), null),
                "CustomLocalTimeDeserializer time");
    }

    @ParameterizedTest(name = "L1-06 boolean ''{0}''")
    @DisplayName("L1-06 boolean")
    @CsvSource(nullValues = "NULL", ignoreLeadingAndTrailingWhitespace = false, value = {
            "X,true",
            "x,true",
            "' X ',true",
            "true,true",
            "false,false",
            "'',NULL",
            "'  ',NULL"
    })
    void bool(String text, Boolean expected) throws IOException {
        assertEquals(expected, new BooleanJsonDeserializer().deserialize(parserOver(text), null));
    }

    public static class FlagRow {
        @JsonProperty("FLAG")
        public Boolean flag;
    }

    @ParameterizedTest(name = "L1-06 SAP flag ''{0}'' fails")
    @DisplayName("L1-06 a SAP flag other than X or blank fails naming field and value")
    @ValueSource(strings = {"0", "1", "N"})
    void sapFlagOtherThanXOrBlankFails(String value) {
        ObjectMapper mapper = new CommonComponentsConfig().sapObjectMapper();

        IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
                () -> mapper.convertValue(Map.of("FLAG", value), FlagRow.class),
                "flag FLAG conversion");

        assertAll(
                () -> assertTrue(e.getMessage().contains("FLAG"), "flag FLAG conversion"),
                () -> assertTrue(e.getMessage().contains("'" + value + "'"), "flag FLAG conversion"));
    }

    @ParameterizedTest(name = "L1-06 blank SAP flag ''{0}''")
    @DisplayName("L1-06 a blank SAP flag through the SAP mapper is null")
    @ValueSource(strings = {"", "  "})
    void blankSapFlagThroughSapMapperIsNull(String value) {
        FlagRow row = new CommonComponentsConfig().sapObjectMapper()
                .convertValue(Map.of("FLAG", value), FlagRow.class);

        assertNull(row.flag, "flag FLAG conversion");
    }

    @ParameterizedTest(name = "L1-06 SAP flag ''{0}'' through the SAP mapper")
    @DisplayName("L1-06 a SAP flag true, false or X in any case through the SAP mapper reads as its value")
    @CsvSource({"true,true", "FALSE,false", "x,true"})
    void sapFlagLiteralThroughSapMapperReadsAsItsValue(String text, Boolean expected) {
        FlagRow row = new CommonComponentsConfig().sapObjectMapper().convertValue(Map.of("FLAG", text), FlagRow.class);

        assertEquals(expected, row.flag, "flag FLAG conversion");
    }

    @ParameterizedTest(name = "L1-06 integer ''{0}''")
    @DisplayName("L1-06 integer")
    @CsvSource(nullValues = "NULL", ignoreLeadingAndTrailingWhitespace = false, value = {
            "42,42",
            "42-,-42",
            "' 7 ',7",
            "0-,0",
            "2147483647,2147483647"
    })
    void integer(String text, Integer expected) throws IOException {
        assertEquals(expected, new IntegerJsonDeserializer().deserialize(parserOver(text), null));
    }

    @ParameterizedTest(name = "L1-06 short ''{0}''")
    @DisplayName("L1-06 short")
    @CsvSource(nullValues = "NULL", ignoreLeadingAndTrailingWhitespace = false, value = {
            "12,12",
            "12-,-12",
            "32767,32767"
    })
    void shortValue(String text, Short expected) throws IOException {
        assertEquals(expected, new ShortJsonDeserializer().deserialize(parserOver(text), null));
    }

    @Test
    @DisplayName("L1-06 integer reads blank text as no value")
    void integerReadsBlankAsNull() {
        assertAll(
                () -> assertNull(new IntegerJsonDeserializer().deserialize(parserOver(""), null),
                        "empty text"),
                () -> assertNull(new IntegerJsonDeserializer().deserialize(parserOver("   "), null),
                        "whitespace-only text"));
    }

    @Test
    @DisplayName("integer rejects malformed text")
    void integerRejectsMalformedText() {
        InvalidFormatException e = assertThrows(InvalidFormatException.class,
                () -> new IntegerJsonDeserializer().deserialize(parserOver("12x"), null),
                "IntegerJsonDeserializer on malformed text");
        assertAll(
                () -> assertTrue(e.getMessage().contains("12x"),
                        "IntegerJsonDeserializer message names the text"),
                () -> assertEquals("12x", e.getValue(), "IntegerJsonDeserializer rejected value"),
                () -> assertEquals(Integer.class, e.getTargetType(), "IntegerJsonDeserializer target type"));
    }

    @Test
    @DisplayName("L1-06 short rejects blank and out-of-range text")
    void shortRejects() {
        assertAll(
                () -> assertThrows(NumberFormatException.class,
                        () -> new ShortJsonDeserializer().deserialize(parserOver("32768"), null)),
                () -> assertThrows(NumberFormatException.class,
                        () -> new ShortJsonDeserializer().deserialize(parserOver(""), null)));
    }

    public static class Row {
        public LocalDate day;
        public Integer count;
        public Boolean flag;
        public Instant at;
    }

    @Test
    @DisplayName("L1-06 the SAP mapper applies the SAP deserializers")
    void sapMapperAppliesDeserializers() throws IOException {
        String json = "{\"day\":\"00000000\",\"count\":\"5-\",\"flag\":\"X\",\"at\":\"20240131123000\"}";

        Row row = new CommonComponentsConfig().sapObjectMapper().readValue(json, Row.class);

        assertAll(
                () -> assertNull(row.day),
                () -> assertEquals(-5, row.count),
                () -> assertEquals(Boolean.TRUE, row.flag),
                () -> assertEquals(Instant.parse("2024-01-31T12:30:00Z"), row.at));
    }

    @Test
    @DisplayName("L1-06 the SAP mapper reads a blank integer as no value")
    void sapMapperReadsBlankIntegerAsNull() throws IOException {
        Row row = new CommonComponentsConfig().sapObjectMapper().readValue("{\"count\":\"\"}", Row.class);

        assertNull(row.count, "blank count");
    }
}
