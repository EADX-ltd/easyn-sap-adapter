package com.eadx.bol.odptokafka.adapter.sample;

import com.eadx.bol.odptokafka.adapter.kafka.producer.base.BaseKafkaProducer;
import com.eadx.bol.odptokafka.common.util.BeanNames;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

/**
 * Extension point "producer" of the sample table: maps each DTO to its Avro record, keys it with
 * {@link SalesOrganizationDexKeyExtractor} and sends it to the table topic of {@link SampleTable}, as
 * {@link BaseKafkaProducer} does for every table.
 */
@Component
public class SalesOrganizationDexProducer
        extends BaseKafkaProducer<String, SalesOrganizationDex, CSALESORGANIZATIONDEX> {

    /**
     * Binds the application's Kafka template, the sample's key extractor and mapper; the topic follows from
     * {@code SampleTable.C_SALESORGANIZATIONDEX}.
     *
     * @param kafkaTemplate the Kafka template the records are sent with
     * @param keyExtractor  the record key of a row
     * @param mapper        the DTO-to-Avro mapper
     * @param objectMapper  the default JSON mapper
     */
    public SalesOrganizationDexProducer(KafkaTemplate<String, CSALESORGANIZATIONDEX> kafkaTemplate,
                                        SalesOrganizationDexKeyExtractor keyExtractor,
                                        SalesOrganizationDexMapper mapper,
                                        @Qualifier(BeanNames.DEFAULT_MAPPER) ObjectMapper objectMapper) {
        super(kafkaTemplate, keyExtractor, mapper, SalesOrganizationDex.class, CSALESORGANIZATIONDEX.class,
                objectMapper, SampleTable.C_SALESORGANIZATIONDEX);
    }
}
