package com.eadx.bol.odptokafka.adapter.service.base;

import com.eadx.bol.odptokafka.adapter.odp.impl.JcoClientProperties;
import com.eadx.bol.odptokafka.adapter.odp.impl.OdpProperties;
import com.eadx.bol.odptokafka.common.configuration.CommonComponentsConfig;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.databind.exc.InvalidFormatException;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.time.LocalTime;
import java.util.HashMap;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * Pins that a SAP row whose time cell no time form reads fails its conversion through
 * {@link AbstractOdpService#convertToDto(Map)}, as an unparseable date does, instead of producing a DTO with a null
 * time; a SAP time in its captured form still converts. The SAP object mapper and its deserializers run for real.
 */
class AbstractOdpServiceTimeTest {

    /** A one-field DTO standing in for a table DTO with a SAP time column. */
    public static class TimeRow {
        @JsonProperty("UZEIT")
        public LocalTime uzeit;
        @JsonProperty("MANDT")
        public String mandt;
    }

    private static AbstractOdpService<Object, TimeRow, Object> newService() {
        AbstractOdpService<Object, TimeRow, Object> service = new TimeRowService();
        service.bindSettings(new JcoClientProperties("000", null, null, null, null, null, null, null, null, null),
                new OdpProperties(null, new OdpProperties.Load(Duration.parse("PT30M")), null),
                new CsvBatchProperties(null), new ProducerBatchProperties(0), new SapProperties("0"));
        return service;
    }

    /**
     * The service of table TIMEROW with the real SAP object mapper: this test-only subclass names the table.
     */
    private static final class TimeRowService extends AbstractOdpService<Object, TimeRow, Object> {

        TimeRowService() {
            super(new OdpServiceTable<>(null, TimeRow.class, null), new OdpServicePipeline<>(null, null, null),
                    new ServiceObjectMappers(null, new CommonComponentsConfig().sapObjectMapper()));
        }

        @Override
        public String getTableName() {
            return "TIMEROW";
        }
    }

    @Test
    @DisplayName("a row with an unparseable time fails its conversion")
    void unparseableTimeFailsConversion() {
        AbstractOdpService<Object, TimeRow, Object> service = newService();
        Map<String, String> row = new HashMap<>();
        row.put("UZEIT", "25:61:00");

        IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> service.convertToDto(row),
                "table TIMEROW field UZEIT: conversion");

        InvalidFormatException cause = null;
        for (Throwable t = e; t != null && cause == null; t = t.getCause()) {
            if (t instanceof InvalidFormatException invalid) {
                cause = invalid;
            }
        }
        assertNotNull(cause, "table TIMEROW field UZEIT: no InvalidFormatException in the cause chain");
        assertEquals(LocalTime.class, cause.getTargetType(), "table TIMEROW field UZEIT: target type");
    }

    @Test
    @DisplayName("a row with a SAP time converts")
    void sapTimeConverts() throws Exception {
        AbstractOdpService<Object, TimeRow, Object> service = newService();
        Map<String, String> row = new HashMap<>();
        row.put("UZEIT", "12:30:45");

        TimeRow dto = service.convertToDto(row);

        assertEquals(LocalTime.of(12, 30, 45), dto.uzeit, "table TIMEROW field UZEIT");
    }
}
