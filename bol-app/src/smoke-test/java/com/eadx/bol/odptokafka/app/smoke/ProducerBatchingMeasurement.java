package com.eadx.bol.odptokafka.app.smoke;

import com.eadx.bol.odptokafka.app.replay.NativeJcoLibrary;
import com.eadx.bol.odptokafka.app.replay.PerRowCostMeasurement;
import io.confluent.kafka.serializers.AbstractKafkaSchemaSerDeConfig;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.extension.ExtendWith;
import org.springframework.boot.autoconfigure.kafka.KafkaProperties;
import org.springframework.boot.context.properties.bind.Binder;
import org.springframework.boot.context.properties.source.MapConfigurationPropertySource;
import org.springframework.core.io.ClassPathResource;
import org.springframework.core.io.support.PropertiesLoaderUtils;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.testcontainers.DockerClientFactory;
import org.testcontainers.kafka.ConfluentKafkaContainer;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.fail;

/**
 * On-demand measurement of the producer send: the records the per-row path produces for the table
 * {@link PerRowCostMeasurement} measures (the sample recording's), repeated to at least {@value #MIN_ROWS_PER_RUN}
 * rows per run, go through a real {@link KafkaTemplate} to one Confluent broker in a container, in chunks of
 * {@value #CHUNK} rows, each chunk awaited as {@code KafkaBatchSender} does. Today's producer settings are the
 * {@code spring.kafka.producer.*} keys of {@code common.properties}, bound with Spring Boot's {@link KafkaProperties};
 * the variants add explicit {@code linger.ms} and {@code batch.size}. The broker address comes only from the
 * container object; the Avro serializer is the real one over a mock schema registry. Three warm-up runs, then the
 * median rows per second of five measured runs per variant, printed as one {@code [measure] send} line per variant
 * and written to {@code target/measure/send.txt}. Its name matches no Surefire include; it runs through
 * {@code -Pbroker-smoke -Dbroker-smoke.tests=ProducerBatchingMeasurement} and needs Docker.
 */
@ExtendWith(NativeJcoLibrary.class)
class ProducerBatchingMeasurement {

    private static final int MIN_ROWS_PER_RUN = 100_000;
    private static final int WARM_UPS = 3;
    private static final int RUNS = 5;
    /**
     * The value of {@code kafka.producer.batch.size} in {@code generated.properties} of bol-adapter: rows awaited
     * together.
     */
    private static final int CHUNK = 500;
    private static final String PRODUCER_PREFIX = "spring.kafka.producer.";
    private static final String REGISTRY = "mock://batching-measure";

    /** One producer setting: its name in the output line and the explicit keys it adds (none for today's). */
    private record Variant(String name, Map<String, Object> overrides) {
    }

    private static final List<Variant> VARIANTS = List.of(
            new Variant("default", Map.of()),
            explicit(20, 65_536),
            explicit(100, 65_536),
            explicit(100, 262_144));

    private static ConfluentKafkaContainer kafka;

    @BeforeAll
    static void startBroker() {
        if (!DockerClientFactory.instance().isDockerAvailable()) {
            fail("Docker is needed for the broker-smoke profile: start Docker and rerun");
        }
        kafka = new ConfluentKafkaContainer(SmokeImages.image(SmokeImages.KAFKA));
        kafka.start();
    }

    @AfterAll
    static void stopBroker() {
        if (kafka != null) {
            kafka.stop();
        }
    }

    @Test
    @Timeout(value = 1800, unit = TimeUnit.SECONDS)
    @DisplayName("producer send rows per second with today's and with explicit linger.ms and batch.size")
    void measure() throws Exception {
        List<ProducerRecord<Object, Object>> fixture = PerRowCostMeasurement.fixtureRecords();
        assertFalse(fixture.isEmpty(), "the per-row path produced no record");
        int passes = (MIN_ROWS_PER_RUN + fixture.size() - 1) / fixture.size();
        int rowsPerRun = passes * fixture.size();
        Map<String, Object> today = todaysProducerProperties();

        List<String> lines = new ArrayList<>();
        int topicNo = 0;
        for (Variant variant : VARIANTS) {
            String suffix = "_M" + topicNo++;
            createTopics(fixture, suffix);
            Map<String, Object> props = new LinkedHashMap<>(today);
            props.putAll(variant.overrides());
            props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers());
            props.put(AbstractKafkaSchemaSerDeConfig.SCHEMA_REGISTRY_URL_CONFIG, REGISTRY);
            DefaultKafkaProducerFactory<Object, Object> factory = new DefaultKafkaProducerFactory<>(props);
            try {
                KafkaTemplate<Object, Object> template = new KafkaTemplate<>(factory);
                double[] rowsPerSec = new double[RUNS];
                for (int i = 0; i < WARM_UPS + RUNS; i++) {
                    long start = System.nanoTime();
                    send(template, fixture, passes, suffix);
                    long nanos = System.nanoTime() - start;
                    if (i >= WARM_UPS) {
                        rowsPerSec[i - WARM_UPS] = rowsPerRun * 1e9 / nanos;
                    }
                }
                lines.add(String.format(Locale.ROOT, "[measure] send variant=%s rowsPerRun=%d runs=%d medianRowsPerSec=%.0f",
                        variant.name(), rowsPerRun, RUNS, PerRowCostMeasurement.median(rowsPerSec)));
            } finally {
                factory.destroy();
            }
            deleteTopics(fixture, suffix);
        }

        lines.forEach(System.out::println);
        Path dir = Path.of(System.getProperty("basedir", "."), "target", "measure");
        Files.createDirectories(dir);
        Files.write(dir.resolve("send.txt"), lines);
    }

    private static Variant explicit(int lingerMs, int batchSizeBytes) {
        return new Variant("linger.ms=" + lingerMs + ",batch.size=" + batchSizeBytes,
                Map.of(ProducerConfig.LINGER_MS_CONFIG, lingerMs, ProducerConfig.BATCH_SIZE_CONFIG, batchSizeBytes));
    }

    /** The records {@code passes} times over, in chunks of {@value #CHUNK}, each chunk awaited before the next. */
    private static void send(KafkaTemplate<Object, Object> template, List<ProducerRecord<Object, Object>> fixture,
                             int passes, String suffix) {
        List<CompletableFuture<SendResult<Object, Object>>> chunk = new ArrayList<>(CHUNK);
        for (int p = 0; p < passes; p++) {
            for (ProducerRecord<Object, Object> r : fixture) {
                chunk.add(template.send(new ProducerRecord<>(r.topic() + suffix, null, null, r.key(), r.value(),
                        new RecordHeaders(r.headers().toArray()))));
                if (chunk.size() == CHUNK) {
                    CompletableFuture.allOf(chunk.toArray(new CompletableFuture<?>[0])).join();
                    chunk.clear();
                }
            }
        }
        CompletableFuture.allOf(chunk.toArray(new CompletableFuture<?>[0])).join();
    }

    /** The {@code spring.kafka.producer.*} keys of {@code common.properties}, as Spring Boot builds them. */
    private static Map<String, Object> todaysProducerProperties() throws Exception {
        Properties common = PropertiesLoaderUtils.loadProperties(new ClassPathResource("common.properties"));
        Map<String, String> producerKeys = new LinkedHashMap<>();
        common.stringPropertyNames().stream().filter(k -> k.startsWith(PRODUCER_PREFIX))
                .forEach(k -> producerKeys.put(k, common.getProperty(k)));
        KafkaProperties bound = new Binder(new MapConfigurationPropertySource(producerKeys))
                .bindOrCreate("spring.kafka", KafkaProperties.class);
        return new LinkedHashMap<>(bound.buildProducerProperties(null));
    }

    private static Set<String> topics(List<ProducerRecord<Object, Object>> fixture, String suffix) {
        Set<String> topics = new LinkedHashSet<>();
        fixture.forEach(r -> topics.add(r.topic() + suffix));
        return topics;
    }

    private static void createTopics(List<ProducerRecord<Object, Object>> fixture, String suffix) throws Exception {
        try (AdminClient admin = admin()) {
            admin.createTopics(topics(fixture, suffix).stream().map(t -> new NewTopic(t, 1, (short) 1)).toList())
                    .all().get(60, TimeUnit.SECONDS);
        }
    }

    /** Drops the variant's topic so the broker's disk holds one variant's records at a time. */
    private static void deleteTopics(List<ProducerRecord<Object, Object>> fixture, String suffix) throws Exception {
        try (AdminClient admin = admin()) {
            admin.deleteTopics(topics(fixture, suffix)).all().get(60, TimeUnit.SECONDS);
        }
    }

    private static AdminClient admin() {
        return AdminClient.create(Map.of(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers()));
    }
}
