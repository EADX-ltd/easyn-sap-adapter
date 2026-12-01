package com.eadx.bol.odptokafka.app.contract;

import com.eadx.bol.odptokafka.adapter.sample.SalesOrganizationDexKeyExtractor;
import com.eadx.bol.odptokafka.adapter.sample.SampleTable;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.avro.Schema;
import org.apache.avro.specific.SpecificRecordBase;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.DynamicTest;
import org.junit.jupiter.api.TestFactory;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.function.Function;
import java.util.stream.Stream;

import static com.eadx.bol.odptokafka.app.AvroFixtureTypes.toJava;
import static com.eadx.bol.odptokafka.app.AvroFixtureTypes.typeKey;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

/**
 * L2-03: each table's key extractor, applied to records written by hand for the table's topic, gives the key the
 * table-topic contract states for each record. The table list is the sample table; its key is the single field
 * {@code SALESORGANIZATION}, so each record's expected key is that field's value, written here by hand.
 * <p>
 * The Avro record is filled from the record's value JSON by this test's own conversion (string, int, long, double,
 * float, boolean, date, time-millis, timestamp-millis); a field of another type is left unset and named when the key
 * differs. Assertion messages name table, record and field only, never a key or a value.
 */
class KeyExtractorFixtureTest {

    private static final ObjectMapper JSON = new ObjectMapper();

    /** One hand-written record of a table: its value JSON with invented values and the key the contract gives it. */
    private record Written(String value, String key) {
    }

    private static final List<SampleTable> TABLES = List.of(SampleTable.C_SALESORGANIZATIONDEX);

    private static final Map<SampleTable, Function<?, String>> EXTRACTORS = Map.of(
            SampleTable.C_SALESORGANIZATIONDEX, new SalesOrganizationDexKeyExtractor());

    private static final Map<SampleTable, List<Written>> RECORDS = Map.of(SampleTable.C_SALESORGANIZATIONDEX, List.of(
            new Written("""
                    {"SALESORGANIZATION": "S100", "SALESORGANIZATIONCURRENCY": "EUR", \
                    "COMPANYCODE": "C200", "INTERCOMPANYBILLINGCUSTOMER": "BILL000001"}""", "S100"),
            new Written("""
                    {"SALESORGANIZATION": "S300", "SALESORGANIZATIONCURRENCY": "USD", \
                    "COMPANYCODE": "C400", "INTERCOMPANYBILLINGCUSTOMER": null}""", "S300")));

    @TestFactory
    @DisplayName("L2-03 each table's key extractor gives the contract's topic keys")
    Stream<DynamicTest> keyExtractorGivesContractKeys() {
        assertFalse(TABLES.isEmpty(), "no table in the table list");
        return TABLES.stream().map(table ->
                DynamicTest.dynamicTest("L2-03 " + table.getTableName(), () -> assertKeys(table)));
    }

    @SuppressWarnings("unchecked")
    private static void assertKeys(SampleTable table) throws Exception {
        String name = table.getTableName();
        List<Written> records = RECORDS.get(table);
        assertNotNull(records, "table " + name + ": no hand-written record");
        assertFalse(records.isEmpty(), "table " + name + ": no hand-written record");
        Function<Object, String> extractor = (Function<Object, String>) EXTRACTORS.get(table);
        assertNotNull(extractor, "table " + name + ": no key extractor");
        Class<?> avroClass = table.getAvroClassType();
        for (int i = 0; i < records.size(); i++) {
            Written written = records.get(i);
            SpecificRecordBase avro = (SpecificRecordBase) avroClass.getDeclaredConstructor().newInstance();
            JsonNode value = JSON.readTree(written.value());
            List<String> unset = new ArrayList<>();
            for (Schema.Field field : avro.getSchema().getFields()) {
                JsonNode node = value.get(field.name());
                if (node == null || node.isNull()) {
                    continue;
                }
                String type = typeKey(field.schema());
                Object converted;
                try {
                    converted = toJava(type, node);
                } catch (RuntimeException e) {
                    // the exception text would carry the value: name table, record, field and type only
                    converted = fail("""
                            table %s: record %d field %s \
                            does not convert to %s""".formatted(name, i, field.name(), type));
                }
                if (converted == null) {
                    unset.add(field.name());
                } else {
                    avro.put(field.name(), converted);
                }
            }

            // assertTrue, not assertEquals: the message names table, record and field only
            assertTrue(Objects.equals(written.key(), extractor.apply(avro)), "table " + name + ": record " + i
                    + " key differs" + (unset.isEmpty() ? "" : " (fields left unset, no conversion: " + unset + ")"));
        }
    }
}
