package com.eadx.bol.odptokafka.app.replay;

import org.apache.kafka.clients.producer.ProducerRecord;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.concurrent.CompletableFuture;

/** Kafka replaced at the template: every record the producer sends is collected, nothing reaches a broker. */
public class CollectingKafkaTemplate extends KafkaTemplate<Object, Object> {

    public final List<ProducerRecord<Object, Object>> sent = new ArrayList<>();

    public CollectingKafkaTemplate() {
        super(new DefaultKafkaProducerFactory<>(new HashMap<>()));
    }

    @Override
    public CompletableFuture<SendResult<Object, Object>> send(String topic, Object key, Object value) {
        return send(new ProducerRecord<>(topic, key, value));
    }

    @Override
    public CompletableFuture<SendResult<Object, Object>> send(ProducerRecord<Object, Object> producerRecord) {
        sent.add(producerRecord);
        return CompletableFuture.completedFuture(new SendResult<>(producerRecord, null));
    }
}
