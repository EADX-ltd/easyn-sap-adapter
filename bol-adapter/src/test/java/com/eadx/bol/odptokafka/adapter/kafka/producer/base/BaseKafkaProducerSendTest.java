package com.eadx.bol.odptokafka.adapter.kafka.producer.base;

import com.eadx.bol.odptokafka.adapter.common.FixedViewClassType;
import com.eadx.bol.odptokafka.adapter.table.TableDefinition;
import com.eadx.bol.odptokafka.adapter.mapper.base.AvroDtoMapper;
import com.eadx.bol.odptokafka.adapter.mapper.base.IdentityAvroDtoMapper;
import com.eadx.bol.odptokafka.common.kafka.RecordFlag;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.header.Header;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.ArgumentMatchers;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;

import java.util.EnumSet;
import java.util.List;
import java.util.concurrent.CompletableFuture;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * Pins the records {@link BaseKafkaProducer} hands to {@link KafkaTemplate#send(ProducerRecord)}: key, value and
 * headers for a load batch, a CSV batch (no flags, no load id) and a keyed record of the caller's own.
 */
class BaseKafkaProducerSendTest {

    private static final String TOPIC = "send-topic";

    /** Stand-in for both the DTO and the Avro record; the mapper returns its argument. */
    public static class Payload {
        public String id;
    }

    private KafkaTemplate<String, Payload> template;
    private BaseKafkaProducer<String, Payload, Payload> producer;
    private Payload payload;

    @BeforeEach
    void createProducer() {
        template = mock();
        when(template.send(ArgumentMatchers.<ProducerRecord<String, Payload>>any())).thenAnswer(inv ->
                CompletableFuture.completedFuture(new SendResult<>(inv.<ProducerRecord<String, Payload>>getArgument(0), null)));
        TableDefinition viewClassType = new FixedViewClassType(null, TOPIC);
        AvroDtoMapper<Payload, Payload> mapper = new IdentityAvroDtoMapper<>();

        producer = new BaseKafkaProducer<>(
                template, p -> "key-" + p.id, mapper, Payload.class, Payload.class, new ObjectMapper(), viewClassType) {
        };
        payload = new Payload();
        payload.id = "1";
    }

    @Test
    @DisplayName("a load batch record carries the extracted key, the value, the flags header and the load id header")
    void loadBatchRecord() {
        List<CompletableFuture<SendResult<String, Payload>>> futures =
                producer.sendBatch(List.of(payload), List.of(EnumSet.of(RecordFlag.DELETED)), 4711L);
        futures.forEach(CompletableFuture::join);

        ProducerRecord<String, Payload> record = sentRecord();
        assertEquals(TOPIC, record.topic());
        assertEquals("key-1", record.key());
        assertSame(payload, record.value());
        assertEquals(2, record.headers().toArray().length, "header count");
        assertEquals("DELETED", header(record, "FLAGS"));
        assertEquals("4711", header(record, "load_id"));
    }

    @Test
    @DisplayName("a CSV batch record carries the extracted key and the value and no header")
    void csvBatchRecord() {
        Long noLoadId = null;
        List<CompletableFuture<SendResult<String, Payload>>> futures =
                producer.sendBatch(List.of(payload), List.of(), noLoadId);
        futures.forEach(CompletableFuture::join);

        ProducerRecord<String, Payload> record = sentRecord();
        assertEquals(TOPIC, record.topic());
        assertEquals("key-1", record.key());
        assertSame(payload, record.value());
        assertEquals(0, record.headers().toArray().length, "header count");
    }

    @Test
    @DisplayName("a keyed record carries the caller's key and the value and no header")
    void keyedRecord() {
        producer.sendAvro("key-1", payload).join();

        ProducerRecord<String, Payload> record = sentRecord();
        assertEquals(TOPIC, record.topic());
        assertEquals("key-1", record.key());
        assertSame(payload, record.value());
        assertEquals(0, record.headers().toArray().length, "header count");
    }

    private ProducerRecord<String, Payload> sentRecord() {
        ArgumentCaptor<ProducerRecord<String, Payload>> captor = ArgumentCaptor.captor();
        verify(template, times(1)).send(captor.capture());
        return captor.getValue();
    }

    private static String header(ProducerRecord<String, Payload> record, String name) {
        Header header = record.headers().lastHeader(name);
        assertNotNull(header, "header " + name);
        return new String(header.value(), UTF_8);
    }
}
