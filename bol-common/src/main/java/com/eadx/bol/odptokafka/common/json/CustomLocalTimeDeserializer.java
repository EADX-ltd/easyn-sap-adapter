package com.eadx.bol.odptokafka.common.json;

import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.databind.DeserializationContext;
import com.fasterxml.jackson.databind.JsonDeserializer;
import com.fasterxml.jackson.databind.exc.InvalidFormatException;

import java.io.IOException;
import java.time.LocalTime;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeFormatterBuilder;
import java.time.format.DateTimeParseException;
import java.time.temporal.ChronoField;
import java.util.Locale;
import java.util.regex.Pattern;

/**
 * Reads a SAP time ({@link LocalTime}). The time form is chosen from the shape of the text (length, colons,
 * fraction, AM/PM marker, zone suffix), the captured SAP form {@code HH:mm:ss} first, and the text is parsed once
 * with that form; a fractional second ({@code HH:mm:ss.f}) is read with 1 to 9 digits, before an AM/PM marker
 * ({@code hh:mm:ss.f a}) too. Blank text gives null; text of no known shape, or text its form does not read,
 * fails with {@link InvalidFormatException} naming the text and {@code LocalTime}, so the row's conversion fails
 * as for an unparseable date.
 * {@code 24:00:00} reads as {@code 00:00} (the formatter's smart resolution).
 */
public class CustomLocalTimeDeserializer extends JsonDeserializer<LocalTime> {

    private static final DateTimeFormatter SAP_TIME = DateTimeFormatter.ofPattern("HH:mm:ss");
    private static final DateTimeFormatter SAP_TIME_COMPACT = DateTimeFormatter.ofPattern("HHmmss");
    private static final DateTimeFormatter HOUR_MINUTE = DateTimeFormatter.ofPattern("HH:mm");
    private static final DateTimeFormatter WITH_FRACTION = new DateTimeFormatterBuilder()
            .appendPattern("HH:mm:ss")
            .appendFraction(ChronoField.NANO_OF_SECOND, 1, 9, true)
            .toFormatter();
    private static final DateTimeFormatter WITH_OFFSET_COLON = DateTimeFormatter.ofPattern("HH:mm:ss XXX");
    private static final DateTimeFormatter WITH_OFFSET = DateTimeFormatter.ofPattern("HH:mm:ss Z");
    private static final DateTimeFormatter WITH_ZONE_NAME =
            DateTimeFormatter.ofPattern("HH:mm:ss z", Locale.ENGLISH);
    private static final DateTimeFormatter AMPM_HOUR_MINUTE = DateTimeFormatter.ofPattern("hh:mm a", Locale.ENGLISH);
    private static final DateTimeFormatter AMPM_TIME = DateTimeFormatter.ofPattern("hh:mm:ss a", Locale.ENGLISH);
    private static final DateTimeFormatter AMPM_WITH_FRACTION = new DateTimeFormatterBuilder()
            .appendPattern("hh:mm:ss")
            .appendFraction(ChronoField.NANO_OF_SECOND, 1, 9, true)
            .appendPattern(" a")
            .toFormatter(Locale.ENGLISH);
    private static final DateTimeFormatter AMPM_O_CLOCK =
            DateTimeFormatter.ofPattern("hh 'o''clock' a", Locale.ENGLISH);

    private static final Pattern SAP_TIME_SHAPE = Pattern.compile("\\d{2}:\\d{2}:\\d{2}");
    private static final Pattern SAP_TIME_COMPACT_SHAPE = Pattern.compile("\\d{6}");
    private static final Pattern HOUR_MINUTE_SHAPE = Pattern.compile("\\d{2}:\\d{2}");
    private static final Pattern WITH_FRACTION_SHAPE = Pattern.compile("\\d{2}:\\d{2}:\\d{2}\\.\\d{1,9}");
    private static final Pattern WITH_OFFSET_COLON_SHAPE = Pattern.compile("\\d{2}:\\d{2}:\\d{2} [+-]\\d{2}:\\d{2}");
    private static final Pattern WITH_OFFSET_SHAPE = Pattern.compile("\\d{2}:\\d{2}:\\d{2} [+-]\\d{4}");
    private static final Pattern WITH_ZONE_NAME_SHAPE = Pattern.compile("\\d{2}:\\d{2}:\\d{2} [A-Za-z].*");
    private static final String AM_MARKER = " AM";
    private static final String PM_MARKER = " PM";
    private static final String O_CLOCK = "o'clock";

    @Override
    public LocalTime deserialize(JsonParser jsonParser, DeserializationContext ctxt) throws IOException {
        String timeString = jsonParser.getText().trim();
        if (timeString.isEmpty()) {
            return null;
        }
        DateTimeFormatter format = formatFor(timeString);
        if (format == null) {
            throw notATime(jsonParser, timeString);
        }
        try {
            return LocalTime.parse(timeString, format);
        } catch (DateTimeParseException e) {
            InvalidFormatException failure = notATime(jsonParser, timeString);
            failure.initCause(e);
            throw failure;
        }
    }

    private static DateTimeFormatter formatFor(String text) {
        if (SAP_TIME_SHAPE.matcher(text).matches()) {
            return SAP_TIME;
        }
        if (SAP_TIME_COMPACT_SHAPE.matcher(text).matches()) {
            return SAP_TIME_COMPACT;
        }
        if (HOUR_MINUTE_SHAPE.matcher(text).matches()) {
            return HOUR_MINUTE;
        }
        if (text.endsWith(AM_MARKER) || text.endsWith(PM_MARKER)) {
            return amPmFormatFor(text.substring(0, text.length() - AM_MARKER.length()));
        }
        if (WITH_FRACTION_SHAPE.matcher(text).matches()) {
            return WITH_FRACTION;
        }
        if (WITH_OFFSET_COLON_SHAPE.matcher(text).matches()) {
            return WITH_OFFSET_COLON;
        }
        if (WITH_OFFSET_SHAPE.matcher(text).matches()) {
            return WITH_OFFSET;
        }
        if (WITH_ZONE_NAME_SHAPE.matcher(text).matches()) {
            return WITH_ZONE_NAME;
        }
        return null;
    }

    private static DateTimeFormatter amPmFormatFor(String clock) {
        if (clock.contains(O_CLOCK)) {
            return AMPM_O_CLOCK;
        }
        long colons = clock.chars().filter(c -> c == ':').count();
        if (colons == 2) {
            return clock.indexOf('.') >= 0 ? AMPM_WITH_FRACTION : AMPM_TIME;
        }
        if (colons == 1) {
            return AMPM_HOUR_MINUTE;
        }
        return null;
    }

    private static InvalidFormatException notATime(JsonParser jsonParser, String text) {
        return InvalidFormatException.from(jsonParser, "Text '" + text + "' is not a SAP time (LocalTime)", text,
                LocalTime.class);
    }

}
