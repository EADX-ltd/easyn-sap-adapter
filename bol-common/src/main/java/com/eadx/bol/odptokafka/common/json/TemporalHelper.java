package com.eadx.bol.odptokafka.common.json;

import org.apache.commons.lang3.StringUtils;

import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeFormatterBuilder;
import java.util.Locale;

import static java.time.temporal.ChronoField.DAY_OF_MONTH;
import static java.time.temporal.ChronoField.HOUR_OF_DAY;
import static java.time.temporal.ChronoField.MINUTE_OF_HOUR;
import static java.time.temporal.ChronoField.MONTH_OF_YEAR;
import static java.time.temporal.ChronoField.NANO_OF_SECOND;
import static java.time.temporal.ChronoField.SECOND_OF_MINUTE;
import static java.time.temporal.ChronoField.YEAR;

final class TemporalHelper {

    /**
     * The SAP source's date format: year first, {@code uuuu-MM-dd} or {@code uuuuMMdd}. Day-first and
     * month-first renderings are not SAP's and are not read.
     */
    static final DateTimeFormatter SAP_DATE = new DateTimeFormatterBuilder()
            .optionalStart().appendValue(YEAR, 4).appendLiteral('-').appendValue(MONTH_OF_YEAR, 2)
            .appendLiteral('-').appendValue(DAY_OF_MONTH, 2).optionalEnd()
            .optionalStart().appendValue(YEAR, 4).appendValue(MONTH_OF_YEAR, 2).appendValue(DAY_OF_MONTH, 2)
            .optionalEnd()
            .toFormatter(Locale.ROOT);

    /**
     * The SAP source's date-time format: year first, {@code uuuu-MM-dd HH:mm:ss},
     * {@code uuuu-MM-dd'T'HH:mm:ss} or {@code uuuuMMddHHmmss}, each with an optional fraction of 1 to 9
     * digits after {@code .} and an optional trailing {@code Z}. The SMART resolver reads
     * {@code 24:00:00} as midnight of the next day.
     */
    static final DateTimeFormatter SAP_DATE_TIME = new DateTimeFormatterBuilder()
            .optionalStart().append(dashedDateTime(' ')).optionalEnd()
            .optionalStart().append(dashedDateTime('T')).optionalEnd()
            .optionalStart().appendValue(YEAR, 4).appendValue(MONTH_OF_YEAR, 2).appendValue(DAY_OF_MONTH, 2)
            .appendValue(HOUR_OF_DAY, 2).appendValue(MINUTE_OF_HOUR, 2).appendValue(SECOND_OF_MINUTE, 2)
            .optionalEnd()
            .optionalStart().appendFraction(NANO_OF_SECOND, 1, 9, true).optionalEnd()
            .optionalStart().appendLiteral('Z').optionalEnd()
            .toFormatter(Locale.ROOT);

    private static DateTimeFormatter dashedDateTime(char dateTimeSeparator) {
        return new DateTimeFormatterBuilder()
                .appendValue(YEAR, 4).appendLiteral('-').appendValue(MONTH_OF_YEAR, 2)
                .appendLiteral('-').appendValue(DAY_OF_MONTH, 2)
                .appendLiteral(dateTimeSeparator)
                .appendValue(HOUR_OF_DAY, 2).appendLiteral(':').appendValue(MINUTE_OF_HOUR, 2)
                .appendLiteral(':').appendValue(SECOND_OF_MINUTE, 2)
                .toFormatter(Locale.ROOT);
    }

    /** Characters a SAP zero date may hold besides its zeros: the separators of SAP's date renderings. */
    private static final String ZERO_DATE_SEPARATORS = "-.: TZ";

    private TemporalHelper() {
    }

    /**
     * Whether the text is SAP's zero date (no date): at least one digit, every digit {@code 0} and
     * nothing else than date separators, e.g. {@code 00000000}, {@code 0000-00-00} or
     * {@code 00000000000000.0000000}.
     */
    static boolean isSapZeroDate(String temporalString) {
        if (StringUtils.isBlank(temporalString) || temporalString.indexOf('0') < 0) {
            return false;
        }
        return temporalString.chars().allMatch(c -> c == '0' || ZERO_DATE_SEPARATORS.indexOf(c) >= 0);
    }

    static String sanitazeTemporalString(String temporalString) {
        return StringUtils.replaceEach(temporalString, new String[]{"'", "\""}, new String[]{"", ""});
    }

}
