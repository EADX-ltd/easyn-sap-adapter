package com.eadx.bol.odptokafka.adapter.kafka.producer.base;

import org.apache.kafka.clients.consumer.ConsumerGroupMetadata;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.MockProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.Cluster;
import org.apache.kafka.common.Node;
import org.apache.kafka.common.PartitionInfo;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.slf4j.MDC;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Pins {@link MdcPropagatingProducer}: a send callback runs under the MDC of the sending thread and the completing
 * thread gets its own MDC back afterwards; every other method reaches the delegate. Kafka's in-JVM
 * {@link MockProducer} stands at the Kafka boundary and completes sends on the calling thread.
 */
class MdcPropagatingProducerTest {

    private static final String TOPIC = "mdc-topic";
    private static final String LOAD_ID = "load_id";
    private static final Node NODE = new Node(0, "broker", 9092);
    private static final PartitionInfo PARTITION = new PartitionInfo(TOPIC, 0, NODE, new Node[]{NODE}, new Node[]{NODE});

    private MockProducer<String, String> delegate;
    private MdcPropagatingProducer<String, String> producer;

    @BeforeEach
    void createProducer() {
        Cluster cluster = new Cluster("cluster", List.of(NODE), List.of(PARTITION), Set.of(), Set.of());
        delegate = new MockProducer<>(cluster, false, new StringSerializer(), new StringSerializer());
        producer = new MdcPropagatingProducer<>(delegate);
        MDC.clear();
    }

    @AfterEach
    void clearMdc() {
        MDC.clear();
    }

    private ProducerRecord<String, String> record() {
        return new ProducerRecord<>(TOPIC, "key", "value");
    }

    @Test
    @DisplayName("the callback runs under the sender's MDC")
    void callbackRunsUnderSenderMdc() {
        AtomicReference<String> seen = new AtomicReference<>("unset");
        MDC.put(LOAD_ID, "L-1");
        producer.send(record(), (metadata, exception) -> seen.set(MDC.get(LOAD_ID)));

        MDC.clear();
        MDC.put(LOAD_ID, "other");
        assertThat(delegate.completeNext()).isTrue();

        assertThat(seen.get()).as("MDC %s seen by the callback", LOAD_ID).isEqualTo("L-1");
    }

    @Test
    @DisplayName("the completing thread's MDC is restored after the callback")
    void completingThreadMdcRestored() {
        MDC.put(LOAD_ID, "L-1");
        producer.send(record(), (metadata, exception) -> MDC.put("extra", "set-in-callback"));

        MDC.clear();
        MDC.put(LOAD_ID, "other");
        delegate.completeNext();

        assertThat(MDC.get(LOAD_ID)).as("MDC %s after the callback", LOAD_ID).isEqualTo("other");
        assertThat(MDC.get("extra")).as("MDC extra after the callback").isNull();
    }

    @Test
    @DisplayName("a completing thread without MDC has none after the callback")
    void completingThreadWithoutMdcStaysEmpty() {
        MDC.put(LOAD_ID, "L-1");
        producer.send(record(), (metadata, exception) -> { });

        MDC.clear();
        delegate.completeNext();

        assertThat(MDC.get(LOAD_ID)).as("MDC %s after the callback", LOAD_ID).isNull();
    }

    @Test
    @DisplayName("a sender without MDC runs the callback with an empty MDC")
    void senderWithoutMdcRunsCallbackWithEmptyMdc() {
        AtomicReference<String> seen = new AtomicReference<>("unset");
        producer.send(record(), (metadata, exception) -> seen.set(MDC.get(LOAD_ID)));

        MDC.put(LOAD_ID, "other");
        delegate.completeNext();

        assertThat(seen.get()).as("MDC %s seen by the callback", LOAD_ID).isNull();
        assertThat(MDC.get(LOAD_ID)).as("MDC %s after the callback", LOAD_ID).isEqualTo("other");
    }

    @Test
    @DisplayName("the callback receives the delegate's metadata and exception")
    void callbackReceivesMetadataAndException() {
        AtomicReference<RecordMetadata> metadataSeen = new AtomicReference<>();
        AtomicReference<Exception> exceptionSeen = new AtomicReference<>();
        producer.send(record(), (metadata, exception) -> metadataSeen.set(metadata));
        producer.send(record(), (metadata, exception) -> exceptionSeen.set(exception));
        RuntimeException failure = new IllegalStateException("send failed");

        delegate.completeNext();
        delegate.errorNext(failure);

        assertThat(metadataSeen.get()).as("metadata of the first send").isNotNull();
        assertThat(metadataSeen.get().topic()).as("topic of the first send").isEqualTo(TOPIC);
        assertThat(exceptionSeen.get()).as("exception of the second send").isSameAs(failure);
    }

    @Test
    @DisplayName("send without callback reaches the delegate")
    void sendWithoutCallbackReachesDelegate() {
        ProducerRecord<String, String> sent = record();

        producer.send(sent);

        assertThat(delegate.history()).as("records the delegate received").containsExactly(sent);
    }

    @Test
    @SuppressWarnings("deprecation")
    @DisplayName("transactions and offsets are delegated")
    void transactionsAndOffsetsAreDelegated() {
        Map<TopicPartition, OffsetAndMetadata> offsets = Map.of(new TopicPartition(TOPIC, 0), new OffsetAndMetadata(7L));

        producer.initTransactions();
        assertThat(delegate.transactionInitialized()).as("transaction initialized").isTrue();
        producer.beginTransaction();
        assertThat(delegate.transactionInFlight()).as("transaction in flight").isTrue();
        producer.sendOffsetsToTransaction(offsets, new ConsumerGroupMetadata("group-a"));
        producer.commitTransaction();
        assertThat(delegate.transactionCommitted()).as("transaction committed").isTrue();

        producer.beginTransaction();
        producer.sendOffsetsToTransaction(offsets, "group-b");
        assertThat(delegate.sentOffsets()).as("offsets sent by group id").isTrue();
        producer.commitTransaction();
        assertThat(delegate.consumerGroupOffsetsHistory()).as("committed offsets per group")
                .containsExactly(Map.of("group-a", offsets), Map.of("group-b", offsets));

        producer.beginTransaction();
        producer.abortTransaction();
        assertThat(delegate.transactionAborted()).as("transaction aborted").isTrue();
    }

    @Test
    @DisplayName("flush completes the delegate's pending sends")
    void flushIsDelegated() {
        producer.send(record(), (metadata, exception) -> { });
        assertThat(delegate.flushed()).as("flushed before flush").isFalse();

        producer.flush();

        assertThat(delegate.flushed()).as("flushed after flush").isTrue();
    }

    @Test
    @DisplayName("partitionsFor and metrics are the delegate's")
    void partitionsForAndMetricsAreDelegated() {
        assertThat(producer.partitionsFor(TOPIC)).as("partitions of %s", TOPIC).containsExactly(PARTITION);
        assertThat(producer.metrics()).as("metrics").isSameAs(delegate.metrics());
    }

    @Test
    @DisplayName("close reaches the delegate")
    void closeIsDelegated() {
        producer.close();

        assertThat(delegate.closed()).as("delegate closed").isTrue();
    }

    @Test
    @DisplayName("close with a timeout reaches the delegate")
    void closeWithTimeoutIsDelegated() {
        producer.close(Duration.ofSeconds(1));

        assertThat(delegate.closed()).as("delegate closed").isTrue();
    }
}
