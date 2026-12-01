package com.eadx.bol.odptokafka.app.smoke;

import com.eadx.bol.odptokafka.adapter.sample.CSALESORGANIZATIONDEX;
import com.eadx.bol.odptokafka.adapter.sample.SalesOrganizationDex;
import com.eadx.bol.odptokafka.adapter.sample.SalesOrganizationDexKeyExtractor;
import com.eadx.bol.odptokafka.adapter.sample.SalesOrganizationDexMapper;
import com.eadx.bol.odptokafka.adapter.sample.SalesOrganizationDexProducer;
import com.eadx.bol.odptokafka.app.replay.OdpCallRecords;
import com.eadx.bol.odptokafka.app.replay.SampleRecording;
import com.eadx.bol.odptokafka.common.kafka.RecordFlag;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.confluent.kafka.schemaregistry.client.CachedSchemaRegistryClient;
import io.confluent.kafka.serializers.AbstractKafkaSchemaSerDeConfig;
import io.confluent.kafka.serializers.KafkaAvroDeserializer;
import io.confluent.kafka.serializers.KafkaAvroDeserializerConfig;
import io.confluent.kafka.serializers.KafkaAvroSerializer;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.config.TopicConfig;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.mapstruct.factory.Mappers;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.testcontainers.DockerClientFactory;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.Network;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.kafka.ConfluentKafkaContainer;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/**
 * Layer 7, checklist id L7-02: the broker check, run only by the Maven profile {@code broker-smoke}. A
 * Confluent broker and schema registry run in containers; the rows of the sample recording go through the sample
 * producer over a real {@link KafkaTemplate} and are read back from the table topic. Expected values come from the
 * table-topic contract (topic, subject, header texts) and from the sample recording (keys and fields). Without Docker
 * the check is skipped, not failed.
 */
class SampleTableTopicBrokerTest {

    private static final String TABLE = "C_SALESORGANIZATIONDEX";
    private static final String TOPIC = "CPT_CSALESORGANIZATIONDEX";
    private static final String SUBJECT = "CPT_CSALESORGANIZATIONDEX-value";
    private static final String FLAGS = "FLAGS";
    private static final String DELETED = "DELETED";
    private static final String LOAD_ID_HEADER = "load_id";
    private static final long LOAD_ID = 4711L;
    private static final Duration READ_WAIT = Duration.ofSeconds(60);

    private static Network network;
    private static ConfluentKafkaContainer kafka;
    private static GenericContainer<?> registry;
    private static String registryUrl;
    private static boolean dockerAvailable;

    @BeforeAll
    static void startBrokerAndRegistry() {
        dockerAvailable = DockerClientFactory.instance().isDockerAvailable();
        if (!dockerAvailable) {
            return;
        }
        network = Network.newNetwork();
        kafka = new ConfluentKafkaContainer(SmokeImages.image(SmokeImages.KAFKA))
                .withNetwork(network)
                .withNetworkAliases("kafka")
                .withListener("kafka:19092");
        kafka.start();
        registry = new GenericContainer<>(SmokeImages.image(SmokeImages.SCHEMA_REGISTRY))
                .withNetwork(network)
                .withExposedPorts(8081)
                .withEnv("SCHEMA_REGISTRY_HOST_NAME", "schema-registry")
                .withEnv("SCHEMA_REGISTRY_LISTENERS", "http://0.0.0.0:8081")
                .withEnv("SCHEMA_REGISTRY_KAFKASTORE_BOOTSTRAP_SERVERS", "PLAINTEXT://kafka:19092")
                .waitingFor(Wait.forHttp("/subjects").forStatusCode(200));
        registry.start();
        registryUrl = "http://" + registry.getHost() + ":" + registry.getMappedPort(8081);
    }

    @BeforeEach
    void requireDocker() {
        assumeTrue(dockerAvailable, "Docker is needed for L7-02: not run");
    }

    @AfterAll
    static void stopAll() {
        if (registry != null) {
            registry.stop();
        }
        if (kafka != null) {
            kafka.stop();
        }
        if (network != null) {
            network.close();
        }
    }

    @Test
    @Timeout(240)
    @DisplayName("L7-02 sample records sent through the sample producer read back from the table topic with key, "
            + "Avro value, FLAGS, load_id and registered subject")
    void sampleRecordsReadBackFromTableTopic() throws Exception {
        createCompactedTopic();
        List<Map<String, String>> rows = OdpCallRecords.rows(SampleRecording.calls());
        assertTrue(rows.stream().anyMatch(SampleTableTopicBrokerTest::deleted),
                "table " + TABLE + ": the sample recording holds a deleted row");
        Map<String, Map<String, String>> rowsByKey = new LinkedHashMap<>();
        rows.forEach(row -> rowsByKey.put(row.get("SALESORGANIZATION"), row));

        send(rows);
        List<ConsumerRecord<String, Object>> records = readTopic(rows.size());

        assertEquals(rows.size(), records.size(), "table " + TABLE + ": records on the table topic");
        assertEquals(rowsByKey.keySet(), records.stream().map(ConsumerRecord::key).collect(Collectors.toSet()),
                "table " + TABLE + ": keys on the table topic");
        for (ConsumerRecord<String, Object> rec : records) {
            assertRecord(rec, rowsByKey.get(rec.key()));
        }
        CachedSchemaRegistryClient client = new CachedSchemaRegistryClient(registryUrl, 10);
        assertTrue(client.getAllSubjects().contains(SUBJECT), "table " + TABLE + ": subject " + SUBJECT + " registered");
    }

    /** Asserts topic, Avro value, {@code FLAGS} and {@code load_id} of one record against its recording row. */
    private static void assertRecord(ConsumerRecord<String, Object> rec, Map<String, String> row) {
        String at = "table " + TABLE + " key " + rec.key() + ": ";
        assertNotNull(row, at + "row in the sample recording");
        assertEquals(TOPIC, rec.topic(), at + "topic");
        assertNotNull(rec.value(), at + "value (a deleted row is the full last image, not a tombstone)");
        CSALESORGANIZATIONDEX value = assertInstanceOf(CSALESORGANIZATIONDEX.class, rec.value(), at + "value type");
        assertEquals(row.get("SALESORGANIZATION"), String.valueOf(value.getSALESORGANIZATION()),
                at + "SALESORGANIZATION");
        assertEquals(row.get("SALESORGANIZATIONCURRENCY"), String.valueOf(value.getSALESORGANIZATIONCURRENCY()),
                at + "SALESORGANIZATIONCURRENCY");
        assertEquals(row.get("COMPANYCODE"), String.valueOf(value.getCOMPANYCODE()), at + "COMPANYCODE");
        assertEquals(row.get("INTERCOMPANYBILLINGCUSTOMER"), String.valueOf(value.getINTERCOMPANYBILLINGCUSTOMER()),
                at + "INTERCOMPANYBILLINGCUSTOMER");
        List<String> flags = headerTexts(rec, FLAGS);
        if (deleted(row)) {
            assertEquals(List.of(DELETED), flags, at + FLAGS + " header on the deleted row");
        } else {
            assertEquals(List.of(), flags, at + FLAGS + " header absent");
        }
        assertEquals(List.of(Long.toString(LOAD_ID)), headerTexts(rec, LOAD_ID_HEADER), at + LOAD_ID_HEADER + " header");
    }

    private static boolean deleted(Map<String, String> row) {
        return "D".equals(row.get("ODQ_CHANGEMODE"));
    }

    /** The UTF-8 texts of every header {@code name} of {@code rec}, in order. */
    private static List<String> headerTexts(ConsumerRecord<String, Object> rec, String name) {
        List<String> texts = new ArrayList<>();
        for (Header h : rec.headers().headers(name)) {
            texts.add(new String(h.value(), StandardCharsets.UTF_8));
        }
        return texts;
    }

    /** Creates the table topic as the contract's topic script does: one partition, compacted. */
    private static void createCompactedTopic() throws Exception {
        Map<String, Object> props = Map.of(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers());
        try (AdminClient admin = AdminClient.create(props)) {
            NewTopic topic = new NewTopic(TOPIC, 1, (short) 1)
                    .configs(Map.of(TopicConfig.CLEANUP_POLICY_CONFIG, TopicConfig.CLEANUP_POLICY_COMPACT));
            admin.createTopics(List.of(topic)).all().get(30, TimeUnit.SECONDS);
        }
    }

    /** Sends one DTO per recording row through the sample producer, a deleted row with the {@code DELETED} flag. */
    private static void send(List<Map<String, String>> rows) throws Exception {
        List<SalesOrganizationDex> dtos = new ArrayList<>();
        List<EnumSet<RecordFlag>> flags = new ArrayList<>();
        for (Map<String, String> row : rows) {
            SalesOrganizationDex dto = new SalesOrganizationDex();
            dto.setSalesOrganization(row.get("SALESORGANIZATION"));
            dto.setSalesOrganizationCurrency(row.get("SALESORGANIZATIONCURRENCY"));
            dto.setCompanyCode(row.get("COMPANYCODE"));
            dto.setIntercompanyBillingCustomer(row.get("INTERCOMPANYBILLINGCUSTOMER"));
            dtos.add(dto);
            flags.add(deleted(row) ? EnumSet.of(RecordFlag.DELETED) : EnumSet.noneOf(RecordFlag.class));
        }
        DefaultKafkaProducerFactory<String, CSALESORGANIZATIONDEX> factory =
                new DefaultKafkaProducerFactory<>(producerConfigs());
        try {
            SalesOrganizationDexProducer producer = new SalesOrganizationDexProducer(
                    new KafkaTemplate<>(factory),
                    new SalesOrganizationDexKeyExtractor(),
                    Mappers.getMapper(SalesOrganizationDexMapper.class),
                    new ObjectMapper());
            List<CompletableFuture<SendResult<String, CSALESORGANIZATIONDEX>>> sent =
                    producer.sendBatch(dtos, flags, LOAD_ID);
            CompletableFuture.allOf(sent.toArray(new CompletableFuture<?>[0])).get(30, TimeUnit.SECONDS);
        } finally {
            factory.destroy();
        }
    }

    private static Map<String, Object> producerConfigs() {
        Map<String, Object> props = new HashMap<>();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers());
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, KafkaAvroSerializer.class);
        props.put(AbstractKafkaSchemaSerDeConfig.SCHEMA_REGISTRY_URL_CONFIG, registryUrl);
        props.put(AbstractKafkaSchemaSerDeConfig.AUTO_REGISTER_SCHEMAS, true);
        props.put(ProducerConfig.ACKS_CONFIG, "all");
        props.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
        return props;
    }

    /** Reads the table topic from its start until {@code expected} records arrived or {@link #READ_WAIT} passed. */
    private static List<ConsumerRecord<String, Object>> readTopic(int expected) {
        Map<String, Object> props = new HashMap<>();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers());
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "l7-02-reader");
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, KafkaAvroDeserializer.class);
        props.put(KafkaAvroDeserializerConfig.SCHEMA_REGISTRY_URL_CONFIG, registryUrl);
        props.put(KafkaAvroDeserializerConfig.SPECIFIC_AVRO_READER_CONFIG, true);
        List<ConsumerRecord<String, Object>> found = new ArrayList<>();
        try (KafkaConsumer<String, Object> consumer = new KafkaConsumer<>(props)) {
            consumer.subscribe(List.of(TOPIC));
            long deadline = System.nanoTime() + READ_WAIT.toNanos();
            while (found.size() < expected && System.nanoTime() < deadline) {
                consumer.poll(Duration.ofMillis(500)).forEach(found::add);
            }
        }
        return found;
    }
}
