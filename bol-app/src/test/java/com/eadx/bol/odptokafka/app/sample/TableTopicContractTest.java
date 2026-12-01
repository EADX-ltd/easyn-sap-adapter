package com.eadx.bol.odptokafka.app.sample;

import com.eadx.bol.odptokafka.adapter.sample.CSALESORGANIZATIONDEX;
import com.eadx.bol.odptokafka.common.kafka.TableTopicName;
import io.confluent.kafka.schemaregistry.testutil.MockSchemaRegistry;
import io.confluent.kafka.serializers.AbstractKafkaSchemaSerDeConfig;
import io.confluent.kafka.serializers.KafkaAvroSerializer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.boot.autoconfigure.kafka.KafkaProperties;
import org.springframework.boot.context.properties.bind.Binder;
import org.springframework.boot.context.properties.bind.PropertySourcesPlaceholdersResolver;
import org.springframework.boot.context.properties.source.ConfigurationPropertySources;
import org.springframework.core.env.MutablePropertySources;
import org.springframework.core.env.PropertiesPropertySource;

import java.io.IOException;
import java.io.Reader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.regex.Pattern;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Pins the README's table-topic contract where no other test does: delivery ({@code acks=all}, idempotence on),
 * the value subject (the registry's default {@code <topic>-value}), compacted topics that are created and never
 * altered, and no compatibility level set anywhere, so the schema registry's default applies.
 * <p>
 * No producer is started and no Spring context is built: the application's property files are read from the module
 * directories, bound to Spring Boot's {@link KafkaProperties} and resolved through Kafka's {@link ProducerConfig};
 * the Schema Registry boundary is a {@code mock://} scope; the topic script is read as text.
 */
class TableTopicContractTest {

    private static final String SCOPE = "table-topic-contract";

    /** Resource directories whose property files the application loads, relative to {@code bol-app/}. */
    private static final List<Path> RESOURCE_DIRS = List.of(
            Path.of("src/main/resources"),
            Path.of("../bol-adapter/src/main/resources"),
            Path.of("../bol-common/src/main/resources"));

    /**
     * The files of {@code application.properties}' {@code spring.config.import} chain, highest precedence first
     * (the last import wins over earlier ones, every import over the importing file).
     */
    private static final List<Path> IMPORT_CHAIN = List.of(
            Path.of("src/main/resources/runtime.properties"),
            Path.of("../bol-adapter/src/main/resources/generated.properties"),
            Path.of("../bol-common/src/main/resources/common.properties"),
            Path.of("src/main/resources/application.properties"),
            Path.of("../bol-adapter/src/main/resources/application.properties"));

    private static final Pattern PRODUCER_SETTING = Pattern.compile(
            "acks|idempoten|partitioner|subject[._]name[._]strategy|auto[._]register|compatibility",
            Pattern.CASE_INSENSITIVE);

    /** The only settings of {@link #PRODUCER_SETTING} the product may carry: they state the contract's values. */
    private static final Set<String> CONTRACT_SETTINGS = Set.of(
            "spring.kafka.producer.acks=all",
            "spring.kafka.properties.auto.register.schemas=true");

    private static final Path TOPIC_SCRIPT = Path.of("../kafka-topics/create_table_topics.sh");

    @AfterAll
    static void dropRegistry() {
        MockSchemaRegistry.dropScope(SCOPE);
    }

    @Test
    @DisplayName("the application's property files leave the producer at acks=all with idempotence on")
    void producerRunsWithAcksAllAndIdempotence() throws IOException {
        Map<String, Object> producer = new HashMap<>(kafkaProperties().buildProducerProperties(null));
        Object servers = producer.get(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG);
        if (servers == null || servers instanceof List<?> list && list.stream().allMatch(s -> s.toString().isBlank())) {
            producer.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
        }

        ProducerConfig config = new ProducerConfig(producer);

        assertTrue(Set.of("all", "-1").contains(config.getString(ProducerConfig.ACKS_CONFIG)),
                "acks is " + config.getString(ProducerConfig.ACKS_CONFIG));
        assertTrue(config.getBoolean(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG), "idempotence");
    }

    @Test
    @DisplayName("no property, Dockerfile or compose file of the application sets idempotence, a partitioner, "
            + "a subject name strategy or a compatibility level, and acks and auto-registration only to all and true")
    void noFileOverridesTheContract() throws IOException {
        List<Path> files = new ArrayList<>(propertyFiles());
        files.add(Path.of("Dockerfile"));
        files.add(Path.of("docker-compose.yml"));

        List<String> offending = new ArrayList<>();
        for (Path file : files) {
            List<String> lines = Files.readAllLines(file, StandardCharsets.UTF_8);
            for (int i = 0; i < lines.size(); i++) {
                String line = lines.get(i).strip();
                boolean comment = line.startsWith("#") || line.startsWith("!");
                if (!comment && PRODUCER_SETTING.matcher(line).find()
                        && !CONTRACT_SETTINGS.contains(line.replace(" ", "").toLowerCase(Locale.ROOT))) {
                    offending.add(file + ":" + (i + 1));
                }
            }
        }

        assertEquals(List.of(), offending, "lines that set a producer or registry setting of the contract");
    }

    @Test
    @DisplayName("the table-topic script creates compacted topics with --if-not-exists and alters none")
    void topicScriptCreatesCompactedTopicsOnly() throws IOException {
        List<String> lines = Files.readAllLines(TOPIC_SCRIPT, StandardCharsets.UTF_8);
        List<String> creates = lines.stream().filter(l -> l.contains("--create")).toList();

        assertFalse(creates.isEmpty(), "the script creates a topic");
        for (String create : creates) {
            int number = lines.indexOf(create) + 1;
            assertTrue(create.contains("--if-not-exists"), TOPIC_SCRIPT + ":" + number + " lacks --if-not-exists");
            assertTrue(create.contains("cleanup.policy=compact"), TOPIC_SCRIPT + ":" + number + " is not compacted");
        }
        assertTrue(lines.stream().noneMatch(l -> l.contains("--alter")), "the script alters a topic");
        assertTrue(lines.stream().noneMatch(l -> l.contains("/config")), "the script calls the registry's /config");
    }

    @Test
    @DisplayName("the value schema of a table topic registers under the subject <topic>-value")
    void valueSchemaRegistersUnderTopicValueSubject() throws Exception {
        Map<String, Object> config = new HashMap<>(kafkaProperties().getProperties());
        config.put(AbstractKafkaSchemaSerDeConfig.SCHEMA_REGISTRY_URL_CONFIG, "mock://" + SCOPE);
        String topic = TableTopicName.of("CSALESORGANIZATIONDEX", null);
        CSALESORGANIZATIONDEX value = CSALESORGANIZATIONDEX.newBuilder()
                .setSALESORGANIZATION("1010")
                .setSALESORGANIZATIONCURRENCY("EUR")
                .setCOMPANYCODE("1010")
                .setINTERCOMPANYBILLINGCUSTOMER("")
                .build();

        try (KafkaAvroSerializer serializer = new KafkaAvroSerializer()) {
            serializer.configure(config, false);
            serializer.serialize(topic, value);
        }

        assertEquals(List.of(topic + "-value"),
                new ArrayList<>(MockSchemaRegistry.getClientForScope(SCOPE).getAllSubjects()), "subjects");
    }

    /** Binds {@code spring.kafka} over every property file of the application, the import chain first. */
    private static KafkaProperties kafkaProperties() throws IOException {
        Set<Path> ordered = new LinkedHashSet<>(IMPORT_CHAIN.stream().map(Path::normalize).toList());
        ordered.addAll(propertyFiles());
        MutablePropertySources sources = new MutablePropertySources();
        for (Path file : ordered) {
            Properties properties = new Properties();
            try (Reader reader = Files.newBufferedReader(file, StandardCharsets.UTF_8)) {
                properties.load(reader);
            }
            sources.addLast(new PropertiesPropertySource(file.toString(), properties));
        }
        Binder binder = new Binder(ConfigurationPropertySources.from(sources),
                new PropertySourcesPlaceholdersResolver(sources));
        return binder.bind("spring.kafka", KafkaProperties.class).orElseGet(KafkaProperties::new);
    }

    /** Every {@code *.properties} file under the application's resource directories. */
    private static List<Path> propertyFiles() throws IOException {
        List<Path> files = new ArrayList<>();
        for (Path dir : RESOURCE_DIRS) {
            try (Stream<Path> walk = Files.walk(dir)) {
                walk.filter(p -> p.toString().endsWith(".properties")).map(Path::normalize).sorted().forEach(files::add);
            }
        }
        return files;
    }
}
