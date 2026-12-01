package com.eadx.bol.odptokafka.adapter.sample;

import com.eadx.bol.odptokafka.adapter.mapper.base.AvroDtoMapper;
import com.eadx.bol.odptokafka.adapter.mapper.base.GeneratedMapperConfig;
import org.mapstruct.BeanMapping;
import org.mapstruct.InheritConfiguration;
import org.mapstruct.InheritInverseConfiguration;
import org.mapstruct.Mapper;
import org.mapstruct.Mapping;
import org.mapstruct.MappingTarget;
import org.mapstruct.NullValuePropertyMappingStrategy;
import org.mapstruct.control.DeepClone;

/**
 * Extension point "mapper" of the sample table: converts, deep-clones, copies and patches between the Avro record
 * {@link CSALESORGANIZATIONDEX} and the DTO {@link SalesOrganizationDex} as {@link AvroDtoMapper} defines; MapStruct
 * writes the implementation at compile time. The Avro fields carry the upper-case CDS element names and the DTO
 * properties are camel case, so the Avro-DTO methods name the four field pairs.
 */
@Mapper(config = GeneratedMapperConfig.class)
public interface SalesOrganizationDexMapper extends AvroDtoMapper<CSALESORGANIZATIONDEX, SalesOrganizationDex> {

    @Override
    @Mapping(target = "salesOrganization", source = "SALESORGANIZATION")
    @Mapping(target = "salesOrganizationCurrency", source = "SALESORGANIZATIONCURRENCY")
    @Mapping(target = "companyCode", source = "COMPANYCODE")
    @Mapping(target = "intercompanyBillingCustomer", source = "INTERCOMPANYBILLINGCUSTOMER")
    SalesOrganizationDex avroToDto(CSALESORGANIZATIONDEX avro);

    @Override
    @InheritInverseConfiguration(name = "avroToDto")
    CSALESORGANIZATIONDEX dtoToAvro(SalesOrganizationDex dto);

    @Override
    @InheritInverseConfiguration(name = "avroToDto")
    @BeanMapping(nullValuePropertyMappingStrategy = NullValuePropertyMappingStrategy.IGNORE,
            mappingControl = DeepClone.class)
    void patchDtoToAvro(@MappingTarget CSALESORGANIZATIONDEX target, SalesOrganizationDex source);

    @Override
    @InheritConfiguration(name = "avroToDto")
    @BeanMapping(nullValuePropertyMappingStrategy = NullValuePropertyMappingStrategy.IGNORE,
            mappingControl = DeepClone.class)
    void patchAvroToDto(@MappingTarget SalesOrganizationDex target, CSALESORGANIZATIONDEX source);

    @Override
    @InheritInverseConfiguration(name = "avroToDto")
    @BeanMapping(mappingControl = DeepClone.class)
    void copyDtoToAvro(@MappingTarget CSALESORGANIZATIONDEX target, SalesOrganizationDex source);

    @Override
    @InheritConfiguration(name = "avroToDto")
    @BeanMapping(mappingControl = DeepClone.class)
    void copyAvroToDto(@MappingTarget SalesOrganizationDex target, CSALESORGANIZATIONDEX source);
}
