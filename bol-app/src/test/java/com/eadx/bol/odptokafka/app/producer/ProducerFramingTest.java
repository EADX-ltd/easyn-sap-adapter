package com.eadx.bol.odptokafka.app.producer;

import com.eadx.bol.odptokafka.adapter.kafka.producer.base.KafkaProducer;
import com.eadx.bol.odptokafka.adapter.mapper.base.AvroDtoMapper;
import com.eadx.bol.odptokafka.adapter.sample.CSALESORGANIZATIONDEX;
import com.eadx.bol.odptokafka.adapter.sample.SalesOrganizationDexKeyExtractor;
import com.eadx.bol.odptokafka.adapter.sample.SalesOrganizationDexMapper;
import com.eadx.bol.odptokafka.adapter.sample.SalesOrganizationDexProducer;
import com.eadx.bol.odptokafka.adapter.sample.SampleTable;
import com.eadx.bol.odptokafka.app.replay.CollectingKafkaTemplate;
import com.eadx.bol.odptokafka.common.configuration.CommonComponentsConfig;
import com.eadx.bol.odptokafka.common.kafka.RecordFlag;
import io.confluent.kafka.schemaregistry.avro.AvroSchema;
import io.confluent.kafka.schemaregistry.testutil.MockSchemaRegistry;
import io.confluent.kafka.serializers.KafkaAvroDeserializer;
import io.confluent.kafka.serializers.KafkaAvroSerializer;
import org.apache.avro.Schema;
import org.apache.avro.generic.GenericRecord;
import org.apache.avro.specific.SpecificRecordBase;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.mapstruct.factory.Mappers;
import org.springframework.kafka.core.KafkaTemplate;

import java.nio.ByteBuffer;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalTime;
import java.util.EnumSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.function.Supplier;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * L4-02: the value the per-table producer sends, framed by Confluent's serializer against a mock registry that holds
 * only the registry schema of the topic, carries the registry frame and reads back under that schema to the same
 * record the test handed to the producer. The table list is the sample table; its registry schema and topic are
 * written here by hand from the table's Avro schema file ({@code C_SalesOrganizationDEX.avsc}, docs left out) and the
 * handed record carries invented values. Kafka is replaced at the template and the registry by
 * {@code MockSchemaRegistry}; the producer, key extractor and mapper are the product's.
 */
class ProducerFramingTest {

    private static final long LOAD_ID = 4711L;
    private static final byte MAGIC_BYTE = 0;

    /** The registry schema of the sample table's topic, written by hand from the table's Avro schema file. */
    private static final String SAMPLE_SCHEMA = """
            {"type": "record", "name": "CSALESORGANIZATIONDEX", "namespace": "com.eadx.bol.odptokafka.adapter.sample",
             "fields": [
              {"name": "SALESORGANIZATION", "type": ["null", "string"], "default": null},
              {"name": "SALESORGANIZATIONCURRENCY", "type": ["null", "string"], "default": null},
              {"name": "COMPANYCODE", "type": ["null", "string"], "default": null},
              {"name": "INTERCOMPANYBILLINGCUSTOMER", "type": ["null", "string"], "default": null}
             ]}""";

    /** One table of the table list: its topic, registry schema, a hand-written record and the product's parts. */
    private record Table(String name, String topic, String schema, SpecificRecordBase handed,
                         AvroDtoMapper<Object, Object> mapper, KafkaProducer<Object, Object, Object> producer,
                         CollectingKafkaTemplate template) {
    }

    private static final Map<SampleTable, Supplier<Table>> TABLES = Map.of(
            SampleTable.C_SALESORGANIZATIONDEX, ProducerFramingTest::sample);

    static Stream<SampleTable> tables() {
        return Stream.of(SampleTable.C_SALESORGANIZATIONDEX);
    }

    @ParameterizedTest(name = "L4-02 framed value reads back under the registry schema: {0}")
    @MethodSource("tables")
    void framedValueReadsBack(SampleTable sampleTable) throws Exception {
        Supplier<Table> rig = TABLES.get(sampleTable);
        assertNotNull(rig, sampleTable + ": no table rig");
        Table t = rig.get();
        String table = t.name();
        String topic = t.topic();
        String schemaString = t.schema();
        Schema registrySchema = new Schema.Parser().parse(schemaString);

        SpecificRecordBase handed = t.handed();
        CollectingKafkaTemplate template = t.template();
        AvroDtoMapper<Object, Object> mapper = t.mapper();
        KafkaProducer<Object, Object, Object> producer = t.producer();
        Object dto = mapper.avroToDto(handed);
        assertNotNull(dto, table + ": DTO of record 0");
        producer.sendBatch(List.of(dto), List.of(EnumSet.noneOf(RecordFlag.class)), LOAD_ID);

        assertEquals(1, template.sent.size(), table + ": records sent");
        ProducerRecord<Object, Object> sent = template.sent.get(0);
        assertEquals(topic, sent.topic(), table + " record 0: topic");

        String scope = "l4-02-" + table.toLowerCase(Locale.ROOT);
        try {
            int id = MockSchemaRegistry.getClientForScope(scope).register(topic + "-value", new AvroSchema(schemaString));
            Map<String, Object> cfg = Map.of(
                    "schema.registry.url", "mock://" + scope,
                    "auto.register.schemas", false,
                    "use.latest.version", true);

            byte[] framed;
            try (KafkaAvroSerializer ser = new KafkaAvroSerializer()) {
                ser.configure(cfg, false);
                framed = ser.serialize(topic, sent.value());
            }
            assertNotNull(framed, table + " record 0: framed value");
            assertTrue(framed.length > 5, table + " record 0: framed value shorter than the frame");
            assertEquals(MAGIC_BYTE, framed[0], table + " record 0: magic byte");
            assertEquals(id, ByteBuffer.wrap(framed, 1, 4).getInt(), table + " record 0: schema id in the frame");

            Object back;
            try (KafkaAvroDeserializer de = new KafkaAvroDeserializer()) {
                de.configure(Map.of("schema.registry.url", "mock://" + scope, "specific.avro.reader", false), false);
                back = de.deserialize(topic, framed);
            }
            GenericRecord read = assertInstanceOf(GenericRecord.class, back, table + " record 0: read-back value");
            assertEquals(registrySchema, read.getSchema(), table + " record 0: read-back schema is not the registry's");
            assertSameFields(table, handed, read);
        } finally {
            MockSchemaRegistry.dropScope(scope);
        }
    }

    /** The sample table: topic as the contract names it, invented values, the sample's producer built as Spring would. */
    @SuppressWarnings({"unchecked", "rawtypes"})
    private static Table sample() {
        CSALESORGANIZATIONDEX handed = CSALESORGANIZATIONDEX.newBuilder()
                .setSALESORGANIZATION("S100")
                .setSALESORGANIZATIONCURRENCY("EUR")
                .setCOMPANYCODE("C200")
                .setINTERCOMPANYBILLINGCUSTOMER(null)
                .build();
        CollectingKafkaTemplate template = new CollectingKafkaTemplate();
        SalesOrganizationDexMapper mapper = Mappers.getMapper(SalesOrganizationDexMapper.class);
        SalesOrganizationDexProducer producer = new SalesOrganizationDexProducer(
                (KafkaTemplate<String, CSALESORGANIZATIONDEX>) (KafkaTemplate) template,
                new SalesOrganizationDexKeyExtractor(), mapper, new CommonComponentsConfig().objectMapper());
        return new Table(SampleTable.C_SALESORGANIZATIONDEX.getTableName(), "CPT_CSALESORGANIZATIONDEX", SAMPLE_SCHEMA,
                handed, (AvroDtoMapper) mapper, (KafkaProducer) producer, template);
    }

    // ---- helpers -----------------------------------------------------------------------------------------

    /** Every field of the record handed to the producer, by name, against the read-back record; messages carry no value. */
    private static void assertSameFields(String table, SpecificRecordBase handed, GenericRecord read) {
        List<Schema.Field> handedFields = handed.getSchema().getFields();
        assertEquals(handedFields.size(), read.getSchema().getFields().size(), table + " record 0: field count");
        for (Schema.Field f : handedFields) {
            String where = table + " record 0, field " + f.name();
            assertNotNull(read.getSchema().getField(f.name()), where + ": missing from the read-back schema");
            Object expected = normalised(handed.get(f.pos()));
            Object actual = normalised(read.get(f.name()));
            assertTrue(expected.equals(actual), where + ": value differs after framing and read-back");
        }
    }

    /** One comparable form per value: String for text and numbers, epoch-based numbers for date/time, bytes as content. */
    private static Object normalised(Object v) {
        if (v instanceof LocalDate d) {
            return String.valueOf(d.toEpochDay());
        }
        if (v instanceof Instant i) {
            return String.valueOf(i.toEpochMilli());
        }
        if (v instanceof LocalTime t) {
            return String.valueOf(t.toNanoOfDay() / 1_000_000L);
        }
        if (v instanceof ByteBuffer b) {
            return b.duplicate();
        }
        return String.valueOf(v);
    }
}
