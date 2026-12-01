package com.eadx.bol.odptokafka.app.producer;

import com.eadx.bol.odptokafka.adapter.kafka.producer.base.KafkaProducer;
import com.eadx.bol.odptokafka.adapter.sample.CSALESORGANIZATIONDEX;
import com.eadx.bol.odptokafka.adapter.sample.SalesOrganizationDex;
import com.eadx.bol.odptokafka.adapter.sample.SalesOrganizationDexKeyExtractor;
import com.eadx.bol.odptokafka.adapter.sample.SalesOrganizationDexMapper;
import com.eadx.bol.odptokafka.adapter.sample.SalesOrganizationDexProducer;
import com.eadx.bol.odptokafka.adapter.sample.SampleTable;
import com.eadx.bol.odptokafka.app.replay.CollectingKafkaTemplate;
import com.eadx.bol.odptokafka.common.configuration.CommonComponentsConfig;
import com.eadx.bol.odptokafka.common.kafka.RecordFlag;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.header.Header;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.mapstruct.factory.Mappers;
import org.springframework.kafka.core.KafkaTemplate;

import java.nio.charset.StandardCharsets;
import java.util.EnumSet;
import java.util.List;
import java.util.Map;
import java.util.function.Function;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;

/**
 * L4-01: the per-table producer sends the record under the key its key extractor builds, with the flags header for a
 * deleted record and the load id header for a full-load record. The table list is the sample table; the record is a
 * hand-written DTO with invented values, its expected key the value of the table's key field {@code SALESORGANIZATION}
 * and its topic the table topic, both written here as literals. Kafka is replaced at the template, everything else is
 * the product's.
 */
class KafkaProducerTest {

    /** Header names and values as the product's contract states them ({@code Constants}), written here as literals. */
    private static final String FLAGS_HEADER = "FLAGS";
    private static final String LOAD_ID_HEADER = "load_id";
    private static final String DELETED = "DELETED";
    private static final long LOAD_ID = 4711L;

    /** The rig of each table in the table list. */
    private static final Map<SampleTable, Function<SampleTable, Rig>> RIGS = Map.of(
            SampleTable.C_SALESORGANIZATIONDEX, t -> Rig.sample());

    static Stream<SampleTable> tables() {
        return Stream.of(SampleTable.C_SALESORGANIZATIONDEX);
    }

    @ParameterizedTest(name = "L4-01 key and headers of a normal record: {0}")
    @MethodSource("tables")
    void normalRecord(SampleTable table) {
        Rig rig = rig(table);
        rig.producer.sendBatch(List.of(rig.dto), List.of(EnumSet.noneOf(RecordFlag.class)), (Long) null);

        ProducerRecord<Object, Object> sent = only(rig, table.name());
        assertTopicAndKey(rig, sent, table.name());
        assertNull(sent.headers().lastHeader(FLAGS_HEADER), table + " record 0: header " + FLAGS_HEADER + " present");
        assertNull(sent.headers().lastHeader(LOAD_ID_HEADER), table + " record 0: header " + LOAD_ID_HEADER + " present");
    }

    @ParameterizedTest(name = "L4-01 key and flags header of a deleted record: {0}")
    @MethodSource("tables")
    void deletedRecord(SampleTable table) {
        Rig rig = rig(table);
        rig.producer.sendBatch(List.of(rig.dto), List.of(EnumSet.of(RecordFlag.DELETED)), (Long) null);

        ProducerRecord<Object, Object> sent = only(rig, table.name());
        String where = table + " record 0";
        assertTopicAndKey(rig, sent, where);
        assertEquals(DELETED, headerValue(sent, FLAGS_HEADER, where), where + ": header " + FLAGS_HEADER);
        assertNull(sent.headers().lastHeader(LOAD_ID_HEADER), where + ": header " + LOAD_ID_HEADER + " present");
    }

    @ParameterizedTest(name = "L4-01 flags and load id headers of a full-load record: {0}")
    @MethodSource("tables")
    void fullLoadRecord(SampleTable table) {
        Rig rig = rig(table);
        rig.producer.sendBatch(List.of(rig.dto), List.of(EnumSet.noneOf(RecordFlag.class)), LOAD_ID);

        ProducerRecord<Object, Object> sent = only(rig, table.name());
        assertTopicAndKey(rig, sent, table.name());
        assertNull(sent.headers().lastHeader(FLAGS_HEADER), table + " record 0: header " + FLAGS_HEADER + " present");
        assertEquals(String.valueOf(LOAD_ID), headerValue(sent, LOAD_ID_HEADER, table + " record 0"),
                table + " record 0: header " + LOAD_ID_HEADER);
        assertEquals(1, sent.headers().toArray().length, table + " record 0: header count");
    }

    // ---- helpers -----------------------------------------------------------------------------------------

    private static Rig rig(SampleTable table) {
        Function<SampleTable, Rig> rig = RIGS.get(table);
        assertNotNull(rig, table + ": no rig");
        return rig.apply(table);
    }

    private static ProducerRecord<Object, Object> only(Rig rig, String table) {
        assertEquals(1, rig.template.sent.size(), table + ": records sent");
        return rig.template.sent.get(0);
    }

    private static void assertTopicAndKey(Rig rig, ProducerRecord<Object, Object> sent, String where) {
        assertEquals(rig.topic, sent.topic(), where + ": topic");
        assertNotNull(sent.value(), where + ": value");
        assertEquals(rig.expectedKey, sent.key(), where + ": key");
    }

    private static String headerValue(ProducerRecord<Object, Object> sent, String name, String where) {
        Header h = sent.headers().lastHeader(name);
        assertNotNull(h, where + ": header " + name + " missing");
        return new String(h.value(), StandardCharsets.UTF_8);
    }

    /** A table's producer, built as Spring would, over one hand-written DTO of the table. */
    private record Rig(KafkaProducer<Object, Object, Object> producer, CollectingKafkaTemplate template, Object dto,
                       String expectedKey,
                       String topic) {

        /** The sample table: key field {@code SALESORGANIZATION}, invented values, topic as the contract names it. */
        @SuppressWarnings({"unchecked", "rawtypes"})
        static Rig sample() {
            SalesOrganizationDex dto = new SalesOrganizationDex();
            dto.setSalesOrganization("S100");
            dto.setSalesOrganizationCurrency("EUR");
            dto.setCompanyCode("C200");
            dto.setIntercompanyBillingCustomer("BILL000001");

            CollectingKafkaTemplate template = new CollectingKafkaTemplate();
            SalesOrganizationDexProducer producer = new SalesOrganizationDexProducer(
                    (KafkaTemplate<String, CSALESORGANIZATIONDEX>) (KafkaTemplate) template,
                    new SalesOrganizationDexKeyExtractor(),
                    Mappers.getMapper(SalesOrganizationDexMapper.class),
                    new CommonComponentsConfig().objectMapper());
            return new Rig((KafkaProducer) producer, template, dto, "S100", "CPT_CSALESORGANIZATIONDEX");
        }
    }
}
