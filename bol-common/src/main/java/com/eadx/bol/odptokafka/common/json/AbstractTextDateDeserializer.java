package com.eadx.bol.odptokafka.common.json;

import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.databind.DeserializationContext;
import com.fasterxml.jackson.databind.JsonDeserializer;
import com.fasterxml.jackson.databind.exc.InvalidFormatException;
import org.apache.commons.lang3.StringUtils;

import java.io.IOException;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeParseException;

import static com.eadx.bol.odptokafka.common.json.TemporalHelper.isSapZeroDate;
import static com.eadx.bol.odptokafka.common.json.TemporalHelper.sanitazeTemporalString;

/**
 * Reads a date-time value from text with the one format of its source. Blank text and the SAP zero date give
 * null; any other text the format does not read fails with {@link InvalidFormatException}. A subclass turns the
 * parsed {@link LocalDateTime} into its own type.
 *
 * @param <T> the type the deserializer returns
 */
public abstract class AbstractTextDateDeserializer<T> extends JsonDeserializer<T> {

    private final DateTimeFormatter format;
    private final Class<T> type;

    /**
     * Creates a deserializer reading the given format.
     *
     * @param format the format of the source text
     * @param type   the returned type, named in the failure message
     */
    protected AbstractTextDateDeserializer(DateTimeFormatter format, Class<T> type) {
        this.format = format;
        this.type = type;
    }

    @Override
    public T deserialize(JsonParser jsonParser, DeserializationContext ctxt) throws IOException {
        String dateTimeStringRaw = jsonParser.getText().trim();
        if (StringUtils.isBlank(dateTimeStringRaw)) {
            return null;
        }

        String dateTimeString = sanitazeTemporalString(dateTimeStringRaw);
        if (isSapZeroDate(dateTimeString)) {
            return null;
        }
        try {
            return fromLocalDateTime(LocalDateTime.parse(dateTimeString, format));
        } catch (DateTimeParseException e) {
            InvalidFormatException failure = InvalidFormatException.from(jsonParser,
                    type.getSimpleName() + " text does not match the format of its source: " + format,
                    dateTimeStringRaw, type);
            failure.initCause(e);
            throw failure;
        }
    }

    /**
     * Turns the parsed date-time into the returned type.
     *
     * @param dateTime the date-time read from the text
     * @return the value of the returned type
     */
    protected abstract T fromLocalDateTime(LocalDateTime dateTime);
}
