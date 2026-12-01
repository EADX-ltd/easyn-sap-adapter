package com.eadx.bol.odptokafka.adapter.sample;

import com.eadx.bol.odptokafka.adapter.odp.OdpConnector;
import com.eadx.bol.odptokafka.adapter.odp.OdpDataProvider;
import com.eadx.bol.odptokafka.adapter.service.base.AbstractOdpService;
import com.eadx.bol.odptokafka.adapter.service.base.OdpServicePipeline;
import com.eadx.bol.odptokafka.adapter.service.base.OdpServiceTable;
import com.eadx.bol.odptokafka.adapter.service.base.RecordCountCollaborators;
import com.eadx.bol.odptokafka.adapter.service.base.ServiceObjectMappers;
import com.eadx.bol.odptokafka.common.util.BeanNames;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.stereotype.Component;

/**
 * Extension point "service" of the sample table: extracts {@code C_SalesOrganizationDEX} over ODP and hands its rows
 * to {@link SalesOrganizationDexProducer}, as {@link AbstractOdpService} does for every table; the table catalog
 * finds it under the table name of {@link SampleTable}.
 */
@Component
public class SalesOrganizationDexService
        extends AbstractOdpService<String, SalesOrganizationDex, CSALESORGANIZATIONDEX> {

    /**
     * Builds the service with its ODP pipeline, its JSON mappers and its SAP record-count collaborator, the same
     * collaborators every table's service takes.
     *
     * @param odpDataProvider                   the ODP extraction
     * @param mapper                            the Avro-DTO mapper
     * @param producer                          the sample's producer
     * @param objectMapper                      the default JSON mapper
     * @param sapObjectMapper                   the SAP JSON mapper
     * @param odpConnector                      the SAP side of the record count
     */
    @SuppressWarnings("checkstyle:ParameterNumber")
    public SalesOrganizationDexService(OdpDataProvider odpDataProvider,
                                       SalesOrganizationDexMapper mapper,
                                       SalesOrganizationDexProducer producer,
                                       @Qualifier(BeanNames.DEFAULT_MAPPER) ObjectMapper objectMapper,
                                       @Qualifier(BeanNames.SAP_MAPPER) ObjectMapper sapObjectMapper,
                                       OdpConnector odpConnector) {
        super(new OdpServiceTable<>(SampleTable.C_SALESORGANIZATIONDEX, SalesOrganizationDex.class,
                        CSALESORGANIZATIONDEX.class),
                new OdpServicePipeline<>(odpDataProvider, mapper, producer),
                new ServiceObjectMappers(objectMapper, sapObjectMapper),
                new RecordCountCollaborators(odpConnector));
    }
}
