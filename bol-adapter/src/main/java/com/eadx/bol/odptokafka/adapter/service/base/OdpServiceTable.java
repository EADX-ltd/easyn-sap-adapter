package com.eadx.bol.odptokafka.adapter.service.base;

import com.eadx.bol.odptokafka.adapter.table.TableDefinition;

/**
 * The table an {@link AbstractOdpService} serves: its CDS view and the row types it converts between.
 *
 * @param viewClassType the table's definition
 * @param dtoClass      the table's ODP row DTO class
 * @param avroClass     the table's Avro value class
 * @param <DTO>         the table's ODP row DTO
 * @param <AVRO>        the table's Avro value type
 */
public record OdpServiceTable<DTO, AVRO>(TableDefinition viewClassType, Class<DTO> dtoClass, Class<AVRO> avroClass) {
}
