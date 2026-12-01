package com.eadx.bol.odptokafka.adapter.sample;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.SoftAssertions.assertSoftly;

/**
 * Pins the sample mapper through its interface: the four CDS field pairs map both ways, the patch methods leave a
 * target field whose source is {@code null}, the copy methods overwrite every field and the clone methods return an
 * equal, separate object.
 */
class SalesOrganizationDexMapperTest {

    private final SalesOrganizationDexMapper mapper = new SalesOrganizationDexMapperImpl();

    private static CSALESORGANIZATIONDEX avro(String org, String currency, String companyCode, String customer) {
        return CSALESORGANIZATIONDEX.newBuilder()
                .setSALESORGANIZATION(org)
                .setSALESORGANIZATIONCURRENCY(currency)
                .setCOMPANYCODE(companyCode)
                .setINTERCOMPANYBILLINGCUSTOMER(customer)
                .build();
    }

    private static SalesOrganizationDex dto(String org, String currency, String companyCode, String customer) {
        SalesOrganizationDex dto = new SalesOrganizationDex();
        dto.setSalesOrganization(org);
        dto.setSalesOrganizationCurrency(currency);
        dto.setCompanyCode(companyCode);
        dto.setIntercompanyBillingCustomer(customer);
        return dto;
    }

    private static void assertAvro(CSALESORGANIZATIONDEX actual, String org, String currency, String companyCode,
                                   String customer) {
        assertSoftly(softly -> {
            softly.assertThat(actual.getSALESORGANIZATION()).as("SALESORGANIZATION").isEqualTo(org);
            softly.assertThat(actual.getSALESORGANIZATIONCURRENCY()).as("SALESORGANIZATIONCURRENCY")
                    .isEqualTo(currency);
            softly.assertThat(actual.getCOMPANYCODE()).as("COMPANYCODE").isEqualTo(companyCode);
            softly.assertThat(actual.getINTERCOMPANYBILLINGCUSTOMER()).as("INTERCOMPANYBILLINGCUSTOMER")
                    .isEqualTo(customer);
        });
    }

    private static void assertDto(SalesOrganizationDex actual, String org, String currency, String companyCode,
                                  String customer) {
        assertSoftly(softly -> {
            softly.assertThat(actual.getSalesOrganization()).as("salesOrganization").isEqualTo(org);
            softly.assertThat(actual.getSalesOrganizationCurrency()).as("salesOrganizationCurrency")
                    .isEqualTo(currency);
            softly.assertThat(actual.getCompanyCode()).as("companyCode").isEqualTo(companyCode);
            softly.assertThat(actual.getIntercompanyBillingCustomer()).as("intercompanyBillingCustomer")
                    .isEqualTo(customer);
        });
    }

    @Test
    @DisplayName("avroToDto maps the four CDS fields to the DTO")
    void avroToDtoMapsTheFourFields() {
        SalesOrganizationDex result = mapper.avroToDto(avro("S100", "EUR", "C100", "CUST000001"));

        assertDto(result, "S100", "EUR", "C100", "CUST000001");
    }

    @Test
    @DisplayName("dtoToAvro maps the four DTO fields to the Avro record")
    void dtoToAvroMapsTheFourFields() {
        CSALESORGANIZATIONDEX result = mapper.dtoToAvro(dto("S200", "USD", "C200", "CUST000002"));

        assertAvro(result, "S200", "USD", "C200", "CUST000002");
    }

    @Test
    @DisplayName("patchDtoToAvro leaves a target field whose source is null")
    void patchDtoToAvroLeavesTargetFieldWhoseSourceIsNull() {
        CSALESORGANIZATIONDEX target = avro("S100", "EUR", "C100", "CUST000001");

        mapper.patchDtoToAvro(target, dto("S200", null, "C200", null));

        assertAvro(target, "S200", "EUR", "C200", "CUST000001");
    }

    @Test
    @DisplayName("patchAvroToDto leaves a target field whose source is null")
    void patchAvroToDtoLeavesTargetFieldWhoseSourceIsNull() {
        SalesOrganizationDex target = dto("S100", "EUR", "C100", "CUST000001");

        mapper.patchAvroToDto(target, avro(null, "USD", null, "CUST000002"));

        assertDto(target, "S100", "USD", "C100", "CUST000002");
    }

    @Test
    @DisplayName("copyDtoToAvro overwrites every target field")
    void copyDtoToAvroOverwritesEveryTargetField() {
        CSALESORGANIZATIONDEX target = avro("S100", "EUR", "C100", "CUST000001");

        mapper.copyDtoToAvro(target, dto("S200", null, "C200", null));

        assertAvro(target, "S200", null, "C200", null);
    }

    @Test
    @DisplayName("copyAvroToDto overwrites every target field")
    void copyAvroToDtoOverwritesEveryTargetField() {
        SalesOrganizationDex target = dto("S100", "EUR", "C100", "CUST000001");

        mapper.copyAvroToDto(target, avro(null, "USD", null, "CUST000002"));

        assertDto(target, null, "USD", null, "CUST000002");
    }

    @Test
    @DisplayName("a null source maps to null")
    void nullSourceMapsToNull() {
        assertThat(mapper.avroToDto(null)).as("avroToDto(null)").isNull();
        assertThat(mapper.dtoToAvro(null)).as("dtoToAvro(null)").isNull();
        assertThat(mapper.cloneAvro(null)).as("cloneAvro(null)").isNull();
        assertThat(mapper.cloneDto(null)).as("cloneDto(null)").isNull();
    }

    @Test
    @DisplayName("a null source leaves the target of a patch or copy as it was")
    void nullSourceLeavesTheTargetOfPatchOrCopy() {
        CSALESORGANIZATIONDEX avroTarget = avro("S100", "EUR", "C100", "CUST000001");
        SalesOrganizationDex dtoTarget = dto("S100", "EUR", "C100", "CUST000001");

        mapper.patchDtoToAvro(avroTarget, null);
        mapper.copyDtoToAvro(avroTarget, null);
        mapper.patchAvro(avroTarget, null);
        mapper.copyAvro(avroTarget, null);
        mapper.patchAvroToDto(dtoTarget, null);
        mapper.copyAvroToDto(dtoTarget, null);
        mapper.patchDto(dtoTarget, null);
        mapper.copyDto(dtoTarget, null);

        assertAvro(avroTarget, "S100", "EUR", "C100", "CUST000001");
        assertDto(dtoTarget, "S100", "EUR", "C100", "CUST000001");
    }

    @Test
    @DisplayName("cloneAvro and cloneDto return an equal, separate object")
    void cloneReturnsAnEqualSeparateObject() {
        CSALESORGANIZATIONDEX avro = avro("S100", "EUR", "C100", "CUST000001");
        SalesOrganizationDex dto = dto("S200", "USD", "C200", "CUST000002");

        CSALESORGANIZATIONDEX avroClone = mapper.cloneAvro(avro);
        SalesOrganizationDex dtoClone = mapper.cloneDto(dto);

        assertThat(avroClone).isNotSameAs(avro);
        assertAvro(avroClone, "S100", "EUR", "C100", "CUST000001");
        assertThat(dtoClone).isNotSameAs(dto);
        assertDto(dtoClone, "S200", "USD", "C200", "CUST000002");
    }

    @Test
    @DisplayName("patchAvro and patchDto leave a target field whose delta is null")
    void patchAvroAndPatchDtoLeaveTargetFieldWhoseDeltaIsNull() {
        CSALESORGANIZATIONDEX avroTarget = avro("S100", "EUR", "C100", "CUST000001");
        SalesOrganizationDex dtoTarget = dto("S100", "EUR", "C100", "CUST000001");

        mapper.patchAvro(avroTarget, avro("S200", null, null, "CUST000002"));
        mapper.patchDto(dtoTarget, dto(null, "USD", "C200", null));

        assertAvro(avroTarget, "S200", "EUR", "C100", "CUST000002");
        assertDto(dtoTarget, "S100", "USD", "C200", "CUST000001");
    }

    @Test
    @DisplayName("copyAvro and copyDto overwrite every target field")
    void copyAvroAndCopyDtoOverwriteEveryTargetField() {
        CSALESORGANIZATIONDEX avroTarget = avro("S100", "EUR", "C100", "CUST000001");
        SalesOrganizationDex dtoTarget = dto("S100", "EUR", "C100", "CUST000001");

        mapper.copyAvro(avroTarget, avro("S200", null, null, "CUST000002"));
        mapper.copyDto(dtoTarget, dto(null, "USD", "C200", null));

        assertAvro(avroTarget, "S200", null, null, "CUST000002");
        assertDto(dtoTarget, null, "USD", "C200", null);
    }
}
