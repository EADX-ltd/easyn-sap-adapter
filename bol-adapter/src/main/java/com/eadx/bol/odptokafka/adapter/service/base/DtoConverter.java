package com.eadx.bol.odptokafka.adapter.service.base;

import com.fasterxml.jackson.databind.JsonMappingException;
import com.fasterxml.jackson.databind.ObjectMapper;

import java.util.Map;

/**
 * Turns one decoded SAP row into the table's DTO: the SAP client goes into the row's client column when the row has
 * none ({@code RCLNT} for ACDOCA, {@code MANDT} for every other table), then the SAP object mapper converts it.
 */
final class DtoConverter<DTO> {

    private static final String RCLNT = "RCLNT";
    private static final String MANDT = "MANDT";
    private static final String ACDOCA_TABLE = "ACDOCA";

    private final ObjectMapper sapObjectMapper;
    private final Class<DTO> dtoClass;
    private final String tableName;
    private final String client;

    DtoConverter(ObjectMapper sapObjectMapper, Class<DTO> dtoClass, String tableName, String client) {
        this.sapObjectMapper = sapObjectMapper;
        this.dtoClass = dtoClass;
        this.tableName = tableName;
        this.client = client;
    }

    /** Converts the row; the row map must be mutable, it receives the client column. */
    DTO convert(Map<String, String> row) throws JsonMappingException {
        if (ACDOCA_TABLE.equals(tableName)) {
            row.putIfAbsent(RCLNT, client);
        } else {
            row.putIfAbsent(MANDT, client);
        }
        return sapObjectMapper.convertValue(row, dtoClass);
    }
}
