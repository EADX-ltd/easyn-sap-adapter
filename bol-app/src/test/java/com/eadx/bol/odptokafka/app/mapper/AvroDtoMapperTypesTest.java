package com.eadx.bol.odptokafka.app.mapper;

import com.eadx.bol.odptokafka.adapter.mapper.base.AvroDtoMapper;
import com.eadx.bol.odptokafka.adapter.sample.CSALESORGANIZATIONDEX;
import com.eadx.bol.odptokafka.adapter.sample.SalesOrganizationDexMapper;
import com.eadx.bol.odptokafka.app.testtables.SapTypesRow;
import com.eadx.bol.odptokafka.app.testtables.SapTypesRowMapper;
import org.apache.avro.specific.SpecificRecordBase;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.mapstruct.factory.Mappers;

import java.lang.reflect.Field;
import java.lang.reflect.Modifier;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalTime;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.function.Supplier;
import java.util.stream.Stream;

import static com.eadx.bol.odptokafka.app.AvroFixtureTypes.typeKey;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * L1-12: the Avro-DTO mapper maps every SAP type both ways.
 * <p>
 * One case per type (Avro type plus logical type, the union with null unwrapped): {@code string} on the sample table's
 * mapper, every field of the sample filled; the types the sample lacks ({@code int}, {@code long}, {@code double},
 * {@code boolean}, {@code int/date}, {@code int/time-millis}, {@code long/timestamp-millis}) on the test-only
 * {@link SapTypesRowMapper}, one field each. The values are invented and stated here, as the Java values Avro's
 * specific classes hold for the type (Avro specification, logical types). Assertion messages name type, table and
 * field only, never the value.
 */
class AvroDtoMapperTypesTest {

    record TypeCase<A extends SpecificRecordBase, D>(String type, String table, AvroDtoMapper<A, D> mapper,
                                                     Supplier<A> newRecord, List<FieldValue> values) {
        @Override
        public String toString() {
            return type;
        }
    }

    /** One field's invented value, under its Avro field name and its DTO property name. */
    record FieldValue(String avroField, String dtoField, Object value) {
    }

    static Stream<Arguments> typeCases() {
        List<FieldValue> sample = List.of(
                new FieldValue("SALESORGANIZATION", "salesOrganization", "S100"),
                new FieldValue("SALESORGANIZATIONCURRENCY", "salesOrganizationCurrency", "EUR"),
                new FieldValue("COMPANYCODE", "companyCode", "C100"),
                new FieldValue("INTERCOMPANYBILLINGCUSTOMER", "intercompanyBillingCustomer", "CUST100"));
        SalesOrganizationDexMapper sampleMapper = Mappers.getMapper(SalesOrganizationDexMapper.class);
        SapTypesRowMapper typesMapper = Mappers.getMapper(SapTypesRowMapper.class);
        List<TypeCase<?, ?>> cases = List.of(
                new TypeCase<>("string", "CSALESORGANIZATIONDEX", sampleMapper, CSALESORGANIZATIONDEX::new, sample),
                typesCase(typesMapper, "int", new FieldValue("ITEM", "itemNumber", 42)),
                typesCase(typesMapper, "long", new FieldValue("ROUTING", "routingNumber", 1234567890123L)),
                typesCase(typesMapper, "double", new FieldValue("AMOUNT", "netAmount", 1234.56d)),
                typesCase(typesMapper, "boolean", new FieldValue("BLOCKED", "blockedFlag", true)),
                typesCase(typesMapper, "int/date", new FieldValue("POSTED", "postingDate", LocalDate.of(2024, 2, 29))),
                typesCase(typesMapper, "int/time-millis",
                        new FieldValue("ENTERED", "entryTime", LocalTime.of(13, 45, 30, 123_000_000))),
                typesCase(typesMapper, "long/timestamp-millis",
                        new FieldValue("CHANGED", "changedAt", Instant.parse("2024-02-29T13:45:30.123Z"))));
        return cases.stream().map(c -> Arguments.of(c.type(), c.table(),
                String.join(",", c.values().stream().map(FieldValue::avroField).toList()), c));
    }

    private static TypeCase<SapTypesRow, ?> typesCase(SapTypesRowMapper mapper, String type, FieldValue value) {
        return new TypeCase<>(type, "SapTypesRow", mapper, SapTypesRow::new, List.of(value));
    }

    @DisplayName("L1-12 every SAP type maps both ways")
    @ParameterizedTest(name = "L1-12 type {0} maps both ways ({1}.{2})")
    @MethodSource("typeCases")
    void typeMapsBothWays(String type, String table, String fields, TypeCase<?, ?> c) throws Exception {
        mapsBothWays(c);
    }

    private static <A extends SpecificRecordBase, D> void mapsBothWays(TypeCase<A, D> c) throws Exception {
        AvroDtoMapper<A, D> mapper = c.mapper();
        A avro = c.newRecord().get();
        for (FieldValue f : c.values()) {
            assertEquals(c.type(), typeKey(avro.getSchema().getField(f.avroField()).schema()),
                    c.table() + "." + f.avroField() + ": schema type");
            avro.put(f.avroField(), f.value());
        }

        D dto = mapper.avroToDto(avro);
        A avroBack = mapper.dtoToAvro(dto);
        for (FieldValue f : c.values()) {
            String where = "type " + c.type() + ", " + c.table() + "." + f.avroField();
            assertTrue(Objects.equals(f.value(), fieldValue(dto, f.dtoField())),
                    where + ": DTO does not carry the Avro value");
            assertTrue(Objects.equals(f.value(), avroBack.get(f.avroField())),
                    where + ": Avro -> DTO -> Avro changed the field");
        }
        String where = "type " + c.type() + ", " + c.table();
        assertTrue(avro.equals(avroBack), where + ": Avro -> DTO -> Avro changed the record");

        D dtoBack = mapper.avroToDto(mapper.dtoToAvro(dto));
        assertEquals(List.of(), differingFields(dto, dtoBack), where + ": DTO -> Avro -> DTO changed these DTO fields");
    }

    private static Object fieldValue(Object dto, String name) throws IllegalAccessException {
        for (Field f : instanceFields(dto.getClass())) {
            if (f.getName().equals(name)) {
                return f.get(dto);
            }
        }
        throw new IllegalStateException("DTO " + dto.getClass().getSimpleName() + " has no field " + name);
    }

    private static List<String> differingFields(Object a, Object b) throws IllegalAccessException {
        List<String> names = new ArrayList<>();
        for (Field f : instanceFields(a.getClass())) {
            if (!Objects.equals(f.get(a), f.get(b))) {
                names.add(f.getName());
            }
        }
        return names;
    }

    private static List<Field> instanceFields(Class<?> type) {
        List<Field> fields = new ArrayList<>();
        for (Class<?> c = type; c != null && c != Object.class; c = c.getSuperclass()) {
            for (Field f : c.getDeclaredFields()) {
                if (!Modifier.isStatic(f.getModifiers())) {
                    f.setAccessible(true);
                    fields.add(f);
                }
            }
        }
        return fields;
    }
}
