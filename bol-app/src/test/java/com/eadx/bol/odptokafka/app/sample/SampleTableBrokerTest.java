package com.eadx.bol.odptokafka.app.sample;

import com.eadx.bol.odptokafka.adapter.sample.CSALESORGANIZATIONDEX;
import com.eadx.bol.odptokafka.adapter.sample.SalesOrganizationDex;
import com.eadx.bol.odptokafka.adapter.sample.SalesOrganizationDexKeyExtractor;
import com.eadx.bol.odptokafka.adapter.sample.SalesOrganizationDexMapper;
import com.eadx.bol.odptokafka.adapter.sample.SalesOrganizationDexProducer;
import com.eadx.bol.odptokafka.common.kafka.RecordFlag;
import com.eadx.bol.odptokafka.common.kafka.TableTopicHeaders;
import com.eadx.bol.odptokafka.common.kafka.TableTopicName;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.confluent.kafka.schemaregistry.testutil.MockSchemaRegistry;
import io.confluent.kafka.serializers.AbstractKafkaSchemaSerDeConfig;
import io.confluent.kafka.serializers.KafkaAvroDeserializer;
import io.confluent.kafka.serializers.KafkaAvroDeserializerConfig;
import io.confluent.kafka.serializers.KafkaAvroSerializer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.mapstruct.factory.Mappers;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.EmbeddedKafkaKraftBroker;

import java.time.Duration;
import java.util.ArrayList;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;

/**
 * The sample table's producer puts one DTO on its table topic as the table-topic contract states: the topic named by
 * {@link TableTopicName} for the Avro record, the escaped single key part as String key, the Avro value under the
 * registry's default subject (auto-registered), and the {@code FLAGS} and {@code load_id} headers. The producer is
 * built by hand from the sample's mapper, key extractor and a real {@link KafkaTemplate}; the broker boundary is an
 * in-JVM {@link EmbeddedKafkaKraftBroker}, the Schema Registry boundary a {@code mock://} scope.
 */
class SampleTableBrokerTest {

    private static final String SCOPE = "sample-table-broker-test";
    private static final Duration READ_WAIT = Duration.ofSeconds(30);
    private static final String BOOTSTRAP_PROPERTY = "spring.kafka.bootstrap-servers";

    private static EmbeddedKafkaKraftBroker broker;
    private static String savedBootstrap;
    private static String savedEmbeddedBrokers;

    @BeforeAll
    static void startBroker() {
        savedBootstrap = System.getProperty(BOOTSTRAP_PROPERTY);
        savedEmbeddedBrokers = System.getProperty(EmbeddedKafkaBroker.SPRING_EMBEDDED_KAFKA_BROKERS);
        broker = new EmbeddedKafkaKraftBroker(1, 1);
        broker.brokerProperty("offsets.topic.replication.factor", "1");
        broker.brokerProperty("transaction.state.log.replication.factor", "1");
        broker.brokerProperty("transaction.state.log.min.isr", "1");
        broker.afterPropertiesSet();
    }

    @AfterAll
    static void stopBrokerAndDropRegistry() {
        try {
            broker.destroy();
        } finally {
            MockSchemaRegistry.dropScope(SCOPE);
            restoreProperty(BOOTSTRAP_PROPERTY, savedBootstrap);
            restoreProperty(EmbeddedKafkaBroker.SPRING_EMBEDDED_KAFKA_BROKERS, savedEmbeddedBrokers);
        }
    }

    /** Sets {@code key} back to {@code saved}, or clears it when there was no value before. */
    private static void restoreProperty(String key, String saved) {
        if (saved == null) {
            System.clearProperty(key);
        } else {
            System.setProperty(key, saved);
        }
    }

    @Test
    @Timeout(120)
    @DisplayName("one sample DTO sent through the producer arrives on the table topic with key, Avro value and headers")
    void sampleDtoArrivesOnTableTopic() throws Exception {
        SalesOrganizationDex dto = new SalesOrganizationDex();
        dto.setSalesOrganization("1010");
        dto.setSalesOrganizationCurrency("EUR");
        dto.setCompanyCode("1010");
        dto.setIntercompanyBillingCustomer("");
        String topic = TableTopicName.of("CSALESORGANIZATIONDEX", null);

        DefaultKafkaProducerFactory<String, CSALESORGANIZATIONDEX> factory =
                new DefaultKafkaProducerFactory<>(producerConfigs());
        try {
            SalesOrganizationDexProducer producer = new SalesOrganizationDexProducer(
                    new KafkaTemplate<>(factory),
                    new SalesOrganizationDexKeyExtractor(),
                    Mappers.getMapper(SalesOrganizationDexMapper.class),
                    new ObjectMapper());
            producer.sendBatch(List.of(dto), List.of(EnumSet.of(RecordFlag.DELETED)), 42L)
                    .get(0).get(30, TimeUnit.SECONDS);
        } finally {
            factory.destroy();
        }

        List<ConsumerRecord<String, Object>> records = readTopic(topic);
        assertEquals(1, records.size(), "records on the sample topic");
        ConsumerRecord<String, Object> record = records.get(0);
        assertEquals(topic, record.topic(), "topic");
        assertEquals("1010", record.key(), "key");
        CSALESORGANIZATIONDEX value = assertInstanceOf(CSALESORGANIZATIONDEX.class, record.value(), "value type");
        assertEquals(dto.getSalesOrganization(), value.getSALESORGANIZATION(), "SALESORGANIZATION");
        assertEquals(dto.getSalesOrganizationCurrency(), value.getSALESORGANIZATIONCURRENCY(),
                "SALESORGANIZATIONCURRENCY");
        assertEquals(dto.getCompanyCode(), value.getCOMPANYCODE(), "COMPANYCODE");
        assertEquals(dto.getIntercompanyBillingCustomer(), value.getINTERCOMPANYBILLINGCUSTOMER(),
                "INTERCOMPANYBILLINGCUSTOMER");
        assertEquals(EnumSet.of(RecordFlag.DELETED), TableTopicHeaders.readFlags(record.headers()),
                TableTopicHeaders.FLAGS + " header");
        assertEquals(42L, TableTopicHeaders.readLoadId(record.headers()), TableTopicHeaders.LOAD_ID + " header");
    }

    private static Map<String, Object> producerConfigs() {
        Map<String, Object> props = new HashMap<>();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, broker.getBrokersAsString());
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, KafkaAvroSerializer.class);
        props.put(AbstractKafkaSchemaSerDeConfig.SCHEMA_REGISTRY_URL_CONFIG, "mock://" + SCOPE);
        props.put(AbstractKafkaSchemaSerDeConfig.AUTO_REGISTER_SCHEMAS, true);
        return props;
    }

    /** Reads the topic from its start until one record arrived or {@link #READ_WAIT} passed. */
    private static List<ConsumerRecord<String, Object>> readTopic(String topic) {
        Map<String, Object> props = new HashMap<>();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, broker.getBrokersAsString());
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "sample-reader-" + topic);
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, KafkaAvroDeserializer.class);
        props.put(KafkaAvroDeserializerConfig.SCHEMA_REGISTRY_URL_CONFIG, "mock://" + SCOPE);
        props.put(KafkaAvroDeserializerConfig.SPECIFIC_AVRO_READER_CONFIG, true);
        List<ConsumerRecord<String, Object>> found = new ArrayList<>();
        try (KafkaConsumer<String, Object> consumer = new KafkaConsumer<>(props)) {
            consumer.subscribe(List.of(topic));
            long deadline = System.nanoTime() + READ_WAIT.toNanos();
            while (found.isEmpty() && System.nanoTime() < deadline) {
                consumer.poll(Duration.ofMillis(500)).forEach(found::add);
            }
        }
        return found;
    }
}
