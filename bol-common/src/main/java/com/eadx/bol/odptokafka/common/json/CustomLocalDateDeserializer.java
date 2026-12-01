package com.eadx.bol.odptokafka.common.json;

import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.databind.DeserializationContext;
import com.fasterxml.jackson.databind.JsonDeserializer;
import com.fasterxml.jackson.databind.exc.InvalidFormatException;

import java.io.IOException;
import java.time.LocalDate;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeParseException;

import static com.eadx.bol.odptokafka.common.json.TemporalHelper.isSapZeroDate;

/**
 * Reads a {@link LocalDate} with the one format of its source. Blank text and the SAP zero date give
 * null; any other text the format does not read fails with {@link InvalidFormatException}.
 */
public class CustomLocalDateDeserializer extends JsonDeserializer<LocalDate> {

    private final DateTimeFormatter format;

    /** Reads the SAP source's format ({@link TemporalHelper#SAP_DATE}). */
    public CustomLocalDateDeserializer() {
        this(TemporalHelper.SAP_DATE);
    }

    /**
     * Reads dates in the given format instead of the SAP one; blank text and the SAP zero date still give null.
     *
     * @param format the pattern every non-blank value must match; must not be null, or the first non-blank value
     *               fails with a {@link NullPointerException}
     */
    public CustomLocalDateDeserializer(DateTimeFormatter format) {
        this.format = format;
    }

    @Override
    public LocalDate deserialize(JsonParser jsonParser, DeserializationContext ctxt) throws IOException {
        String dateString = jsonParser.getText().trim();
        if (dateString.isEmpty() || isSapZeroDate(dateString)) {
            return null;
        }
        try {
            return LocalDate.parse(dateString, format);
        } catch (DateTimeParseException e) {
            InvalidFormatException failure = InvalidFormatException.from(jsonParser,
                    "LocalDate text does not match the format of its source: " + format, dateString, LocalDate.class);
            failure.initCause(e);
            throw failure;
        }
    }

}
