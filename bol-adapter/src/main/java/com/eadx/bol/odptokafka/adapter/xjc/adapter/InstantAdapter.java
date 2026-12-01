package com.eadx.bol.odptokafka.adapter.xjc.adapter;

import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import jakarta.xml.bind.annotation.adapters.XmlAdapter;

/**
 * JAXB adapter between a SAP timestamp string ({@code yyyyMMddHHmmss}) and {@link Instant}, read and written as UTC.
 * A {@code null} or blank string reads as {@code null} and a {@code null} instant writes as {@code null}; a string
 * that is no valid timestamp in that pattern fails with {@link java.time.format.DateTimeParseException}.
 */
public class InstantAdapter extends XmlAdapter<String, Instant> {

    private static final DateTimeFormatter SAP_TIMESTAMP_FORMAT = DateTimeFormatter.ofPattern("yyyyMMddHHmmss");
    
    // Default timezone to use when parsing dates and times
    private static final ZoneId DEFAULT_ZONE = ZoneOffset.UTC;
    
    @Override
    public Instant unmarshal(String v) {
        if (v == null || v.isBlank()) {
            return null;
        }
        
        // Parse the string to a local date time and convert to Instant
        return LocalDateTime.parse(v, SAP_TIMESTAMP_FORMAT)
                .atZone(DEFAULT_ZONE)
                .toInstant();
    }
    
    @Override
    public String marshal(Instant v) {
        if (v == null) {
            return null;
        }
        
        // Convert Instant to string using the formatter
        return SAP_TIMESTAMP_FORMAT.format(v.atZone(DEFAULT_ZONE));
    }
}