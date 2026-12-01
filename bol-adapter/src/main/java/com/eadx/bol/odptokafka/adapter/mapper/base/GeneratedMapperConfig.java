package com.eadx.bol.odptokafka.adapter.mapper.base;

import com.eadx.bol.odptokafka.adapter.markers.BaseExternalView;
import org.apache.avro.specific.SpecificRecord;
import org.mapstruct.MapperConfig;
import org.mapstruct.Mapping;
import org.mapstruct.MappingConstants;
import org.mapstruct.MappingInheritanceStrategy;

/**
 * Shared MapStruct configuration of the per-table mappers: MapStruct writes the implementation of every mapper
 * that names it as a Spring bean, so the component model is set here instead of as a processor option of every
 * compilation. Mapping methods inherit the prototypes declared here automatically.
 */
@MapperConfig(componentModel = MappingConstants.ComponentModel.SPRING,
        mappingInheritanceStrategy = MappingInheritanceStrategy.AUTO_INHERIT_FROM_CONFIG)
public interface GeneratedMapperConfig {

    /**
     * Prototype of every mapping from an Avro record to an external-view DTO, the update forms included.
     * {@link BaseExternalView#getPrimaryKeyProperties()} is key metadata of the view, not data: the Avro
     * record has no source for it, so it is declared ignored here once for all such mappings.
     *
     * @param avro the Avro record the mapping reads
     * @return the external-view DTO the mapping fills
     */
    @Mapping(target = "primaryKeyProperties", ignore = true)
    BaseExternalView avroToExternalView(SpecificRecord avro);
}
