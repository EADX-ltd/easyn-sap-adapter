package com.eadx.bol.odptokafka.adapter.xjc.adapter;
import java.time.LocalDate;
import java.time.format.DateTimeFormatter;
import jakarta.xml.bind.annotation.adapters.XmlAdapter;
/**
 * JAXB adapter between a SAP date string ({@code yyyyMMdd}) and {@link LocalDate}. A {@code null} or blank string
 * reads as {@code null} and a {@code null} date writes as {@code null}; a string that is no valid date in that
 * pattern, SAP's initial date {@code 00000000} included, fails with {@link java.time.format.DateTimeParseException}.
 */
public class LocalDateAdapter extends XmlAdapter<String, LocalDate> {

    private static final DateTimeFormatter SAP_DATE_FORMAT = DateTimeFormatter.ofPattern("yyyyMMdd");

    @Override
    public LocalDate unmarshal(String v) {
        if (v == null || v.isBlank()) {
            return null;
        }
        return LocalDate.parse(v, SAP_DATE_FORMAT);
    }

    @Override
    public String marshal(LocalDate v) {
        if (v == null) {
            return null;
        }
        return SAP_DATE_FORMAT.format(v);
    }
}
