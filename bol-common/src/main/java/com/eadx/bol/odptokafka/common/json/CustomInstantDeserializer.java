package com.eadx.bol.odptokafka.common.json;

import com.fasterxml.jackson.databind.exc.InvalidFormatException;

import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;

/**
 * Reads an {@link Instant} with the one format of its source, as a UTC date-time. Blank text and the SAP
 * zero date give null; any other text the format does not read fails with {@link InvalidFormatException}.
 */
public class CustomInstantDeserializer extends AbstractTextDateDeserializer<Instant> {

    /** Reads the SAP source's format ({@link TemporalHelper#SAP_DATE_TIME}). */
    public CustomInstantDeserializer() {
        this(TemporalHelper.SAP_DATE_TIME);
    }

    /**
     * Reads the given format.
     *
     * @param format the format of the source text
     */
    public CustomInstantDeserializer(DateTimeFormatter format) {
        super(format, Instant.class);
    }

    @Override
    protected Instant fromLocalDateTime(LocalDateTime dateTime) {
        return dateTime.toInstant(ZoneOffset.UTC);
    }
}
