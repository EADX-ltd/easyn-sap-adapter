package com.eadx.bol.odptokafka.adapter.service.base;

import com.eadx.bol.odptokafka.adapter.odp.OdpConnector;
import com.eadx.bol.odptokafka.adapter.odp.RecordCountFilter;
import com.fasterxml.jackson.annotation.JsonProperty;

import java.util.Arrays;
import java.util.Locale;
import java.util.Objects;
import java.util.Set;
import java.util.stream.Collectors;

/**
 * The SAP record count of one table: the whole table or one structured condition, validated against the table's
 * fields before any SAP call. Built per call from the service's current connector.
 */
final class SapRecordCount {

    /** The table's fields per DTO class: the {@code @JsonProperty} names on its declared fields, upper-cased. */
    private static final ClassValue<Set<String>> FIELDS = new ClassValue<>() {
        @Override
        protected Set<String> computeValue(Class<?> dtoClass) {
            return Arrays.stream(dtoClass.getDeclaredFields())
                    .map(f -> f.getAnnotation(JsonProperty.class))
                    .filter(Objects::nonNull)
                    .map(p -> p.value().toUpperCase(Locale.ROOT))
                    .collect(Collectors.toUnmodifiableSet());
        }
    };

    private final OdpConnector odpConnector;
    private final String sapTableName;
    private final Class<?> dtoClass;

    SapRecordCount(OdpConnector odpConnector, String sapTableName, Class<?> dtoClass) {
        this.odpConnector = odpConnector;
        this.sapTableName = sapTableName;
        this.dtoClass = dtoClass;
    }

    /** The record count under one condition; a validation failure is a {@code BolRuntimeException}. */
    Long count(String field, String operator, String value) {
        RecordCountFilter filter = RecordCountFilter.of(sapTableName, FIELDS.get(dtoClass), field, operator, value);
        return odpConnector.getRecords(sapTableName, filter);
    }

    /** The record count of the whole table. */
    Long countAll() {
        return odpConnector.getRecords(sapTableName, null);
    }
}
