package com.eadx.bol.odptokafka.adapter.service.base;

import com.eadx.bol.odptokafka.adapter.kafka.producer.base.KafkaProducer;
import com.eadx.bol.odptokafka.adapter.mapper.base.AvroDtoMapper;
import com.eadx.bol.odptokafka.adapter.odp.OdpDataProvider;

/**
 * The collaborators a table's rows pass through in an {@link AbstractOdpService}: read from SAP, mapped to Avro and sent
 * to the table's topic.
 *
 * @param odpDataProvider reads the table's rows from SAP over ODP
 * @param mapper          maps between the table's DTO and Avro value
 * @param producer        sends the table's records to its topic
 * @param <KEY>           the Avro key type of the table's topic
 * @param <AVRO>          the table's Avro value type
 * @param <DTO>           the table's ODP row DTO
 */
public record OdpServicePipeline<KEY, AVRO, DTO>(OdpDataProvider odpDataProvider,
                                                 AvroDtoMapper<AVRO, DTO> mapper,
                                                 KafkaProducer<KEY, AVRO, DTO> producer) {
}
