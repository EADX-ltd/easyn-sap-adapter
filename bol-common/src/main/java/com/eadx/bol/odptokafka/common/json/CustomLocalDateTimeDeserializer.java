package com.eadx.bol.odptokafka.common.json;

import com.fasterxml.jackson.databind.exc.InvalidFormatException;

import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;

/**
 * Reads a {@link LocalDateTime} with the one format of its source. Blank text and the SAP zero date give
 * null; any other text the format does not read fails with {@link InvalidFormatException}.
 */
public class CustomLocalDateTimeDeserializer extends AbstractTextDateDeserializer<LocalDateTime> {

    /** Reads the SAP source's format ({@link TemporalHelper#SAP_DATE_TIME}). */
    public CustomLocalDateTimeDeserializer() {
        this(TemporalHelper.SAP_DATE_TIME);
    }

    /**
     * Reads the given format.
     *
     * @param format the format of the source text
     */
    public CustomLocalDateTimeDeserializer(DateTimeFormatter format) {
        super(format, LocalDateTime.class);
    }

    @Override
    protected LocalDateTime fromLocalDateTime(LocalDateTime dateTime) {
        return dateTime;
    }
}
