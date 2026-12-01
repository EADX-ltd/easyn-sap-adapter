package com.eadx.bol.odptokafka.adapter.service.base;

import com.fasterxml.jackson.databind.ObjectMapper;

/**
 * The two JSON mappers of an {@link AbstractOdpService}: the default one and the one that reads SAP's field formats.
 *
 * @param objectMapper    the default mapper
 * @param sapObjectMapper the mapper for SAP row values
 */
public record ServiceObjectMappers(ObjectMapper objectMapper, ObjectMapper sapObjectMapper) {
}
