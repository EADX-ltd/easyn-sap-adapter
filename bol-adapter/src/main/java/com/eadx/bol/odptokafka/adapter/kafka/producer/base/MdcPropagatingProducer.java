package com.eadx.bol.odptokafka.adapter.kafka.producer.base;

import org.apache.kafka.clients.consumer.ConsumerGroupMetadata;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.Callback;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.Metric;
import org.apache.kafka.common.MetricName;
import org.apache.kafka.common.PartitionInfo;
import org.apache.kafka.common.TopicPartition;
import org.slf4j.MDC;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Future;

/**
 * A Kafka {@link Producer} that hands every call to its delegate and runs each send's callback under the SLF4J MDC of
 * the thread that sent, so a line the callback logs on the producer's I/O thread (the template's send-failure line)
 * carries the load's {@code table} and {@code loadId}.
 *
 * @param <K> the record key type
 * @param <V> the record value type
 */
public class MdcPropagatingProducer<K, V> implements Producer<K, V> {

    private final Producer<K, V> delegate;

    /**
     * Wraps a producer.
     *
     * @param delegate the producer every call goes to
     */
    public MdcPropagatingProducer(Producer<K, V> delegate) {
        this.delegate = delegate;
    }

    /** Sends through {@link #send(ProducerRecord, Callback)} without a callback. */
    @Override
    public Future<RecordMetadata> send(ProducerRecord<K, V> producerRecord) {
        return send(producerRecord, null);
    }

    /**
     * Sends through the delegate with a callback that runs under the MDC of the sending thread, captured now; the
     * callback thread's own MDC is restored after it.
     */
    @Override
    public Future<RecordMetadata> send(ProducerRecord<K, V> producerRecord, Callback callback) {
        if (callback == null) {
            return delegate.send(producerRecord, null);
        }
        Map<String, String> senderMdc = MDC.getCopyOfContextMap();
        return delegate.send(producerRecord, (metadata, exception) -> {
            Map<String, String> ownMdc = MDC.getCopyOfContextMap();
            setMdc(senderMdc);
            try {
                callback.onCompletion(metadata, exception);
            } finally {
                setMdc(ownMdc);
            }
        });
    }

    private static void setMdc(Map<String, String> context) {
        if (context == null) {
            MDC.clear();
        } else {
            MDC.setContextMap(context);
        }
    }

    /** Delegates. */
    @Override
    public void initTransactions() {
        delegate.initTransactions();
    }

    /** Delegates. */
    @Override
    public void beginTransaction() {
        delegate.beginTransaction();
    }

    /**
     * Delegates.
     *
     * @deprecated as {@link Producer#sendOffsetsToTransaction(Map, String)}
     */
    @Override
    @Deprecated
    public void sendOffsetsToTransaction(Map<TopicPartition, OffsetAndMetadata> offsets, String consumerGroupId) {
        delegate.sendOffsetsToTransaction(offsets, consumerGroupId);
    }

    /** Delegates. */
    @Override
    public void sendOffsetsToTransaction(Map<TopicPartition, OffsetAndMetadata> offsets, ConsumerGroupMetadata groupMetadata) {
        delegate.sendOffsetsToTransaction(offsets, groupMetadata);
    }

    /** Delegates. */
    @Override
    public void commitTransaction() {
        delegate.commitTransaction();
    }

    /** Delegates. */
    @Override
    public void abortTransaction() {
        delegate.abortTransaction();
    }

    /** Delegates. */
    @Override
    public void flush() {
        delegate.flush();
    }

    /** Delegates. */
    @Override
    public List<PartitionInfo> partitionsFor(String topic) {
        return delegate.partitionsFor(topic);
    }

    /** Delegates. */
    @Override
    public Map<MetricName, ? extends Metric> metrics() {
        return delegate.metrics();
    }

    /** Delegates. */
    @Override
    public void close() {
        delegate.close();
    }

    /** Delegates. */
    @Override
    public void close(Duration timeout) {
        delegate.close(timeout);
    }
}
