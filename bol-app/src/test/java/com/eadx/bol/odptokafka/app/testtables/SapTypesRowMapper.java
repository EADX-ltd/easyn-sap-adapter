package com.eadx.bol.odptokafka.app.testtables;

import com.eadx.bol.odptokafka.adapter.mapper.base.AvroDtoMapper;
import com.eadx.bol.odptokafka.adapter.mapper.base.GeneratedMapperConfig;
import org.mapstruct.BeanMapping;
import org.mapstruct.InheritConfiguration;
import org.mapstruct.InheritInverseConfiguration;
import org.mapstruct.Mapper;
import org.mapstruct.MappingConstants;
import org.mapstruct.Mapping;
import org.mapstruct.MappingTarget;
import org.mapstruct.NullValuePropertyMappingStrategy;
import org.mapstruct.control.DeepClone;

/**
 * Test-only mapper between {@link SapTypesRow} and {@link SapTypesRowDto}, declared as the sample table's mapper is
 * (same config, same method set, one {@code @Mapping} per field pair). Its component model is the default one, so the
 * implementation is no Spring bean in the application contexts the tests start.
 */
@Mapper(config = GeneratedMapperConfig.class, componentModel = MappingConstants.ComponentModel.DEFAULT)
public interface SapTypesRowMapper extends AvroDtoMapper<SapTypesRow, SapTypesRowDto> {

    @Override
    @Mapping(target = "itemNumber", source = "ITEM")
    @Mapping(target = "routingNumber", source = "ROUTING")
    @Mapping(target = "netAmount", source = "AMOUNT")
    @Mapping(target = "blockedFlag", source = "BLOCKED")
    @Mapping(target = "postingDate", source = "POSTED")
    @Mapping(target = "entryTime", source = "ENTERED")
    @Mapping(target = "changedAt", source = "CHANGED")
    SapTypesRowDto avroToDto(SapTypesRow avro);

    @Override
    @InheritInverseConfiguration(name = "avroToDto")
    SapTypesRow dtoToAvro(SapTypesRowDto dto);

    @Override
    @InheritInverseConfiguration(name = "avroToDto")
    @BeanMapping(nullValuePropertyMappingStrategy = NullValuePropertyMappingStrategy.IGNORE,
            mappingControl = DeepClone.class)
    void patchDtoToAvro(@MappingTarget SapTypesRow target, SapTypesRowDto source);

    @Override
    @InheritConfiguration(name = "avroToDto")
    @BeanMapping(nullValuePropertyMappingStrategy = NullValuePropertyMappingStrategy.IGNORE,
            mappingControl = DeepClone.class)
    void patchAvroToDto(@MappingTarget SapTypesRowDto target, SapTypesRow source);

    @Override
    @InheritInverseConfiguration(name = "avroToDto")
    @BeanMapping(mappingControl = DeepClone.class)
    void copyDtoToAvro(@MappingTarget SapTypesRow target, SapTypesRowDto source);

    @Override
    @InheritConfiguration(name = "avroToDto")
    @BeanMapping(mappingControl = DeepClone.class)
    void copyAvroToDto(@MappingTarget SapTypesRowDto target, SapTypesRow source);
}
