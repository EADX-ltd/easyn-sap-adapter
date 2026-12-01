package com.eadx.bol.odptokafka.adapter.xjc.adapter;

import java.time.LocalTime;
import java.time.format.DateTimeFormatter;
import jakarta.xml.bind.annotation.adapters.XmlAdapter;

/**
 * JAXB adapter between a SAP time string ({@code HHmmss}) and {@link LocalTime}. A {@code null} or blank string
 * reads as {@code null} and a {@code null} time writes as {@code null}; a string that is no valid time in that
 * pattern fails with {@link java.time.format.DateTimeParseException}.
 */
public class LocalTimeAdapter extends XmlAdapter<String, LocalTime> {

    private static final DateTimeFormatter SAP_TIME_FORMAT = DateTimeFormatter.ofPattern("HHmmss");

    @Override
    public LocalTime unmarshal(String v) {
        if (v == null || v.isBlank()) {
            return null;
        }
        return LocalTime.parse(v, SAP_TIME_FORMAT);
    }

    @Override
    public String marshal(LocalTime v) {
        if (v == null) {
            return null;
        }
        return SAP_TIME_FORMAT.format(v);
    }
}