package com.eadx.bol.odptokafka.adapter.service.base;

import com.eadx.bol.odptokafka.adapter.common.FixedViewClassType;
import com.eadx.bol.odptokafka.adapter.kafka.producer.base.BaseKafkaProducer;
import com.eadx.bol.odptokafka.adapter.mapper.base.IdentityAvroDtoMapper;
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

import java.util.Arrays;
import java.util.List;
import java.util.concurrent.CompletableFuture;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * Pins the header keys and bytes of the table topic as the load path writes them: {@link KafkaBatchSender} over a real
 * {@link BaseKafkaProducer}, with only {@link KafkaTemplate} faked. The expected bytes are the contract's text written
 * out literally (header {@code FLAGS} = {@code DELETED}, header {@code load_id} = the load id as decimal text), so the
 * test names no flag type and runs unchanged when the header types move.
 */
class KafkaBatchSenderHeaderBytesTest {

    private static final String TOPIC = "header-bytes-topic";

    private static final String FLAGS = "FLAGS";
    private static final String LOAD_ID = "load_id";

    /** UTF-8 of {@code DELETED}. */
    private static final byte[] DELETED_BYTES = {0x44, 0x45, 0x4C, 0x45, 0x54, 0x45, 0x44};

    /** UTF-8 of {@code 4711}, the decimal text of the load id. */
    private static final byte[] LOAD_ID_4711_BYTES = {0x34, 0x37, 0x31, 0x31};

    /** Stand-in for both the DTO and the Avro record; the mapper returns its argument. */
    public static class Payload {
        public String id;
    }

    private KafkaTemplate<String, Payload> template;
    private BaseKafkaProducer<String, Payload, Payload> producer;

    @BeforeEach
    void createProducer() {
        template = mock();
        when(template.send(ArgumentMatchers.<ProducerRecord<String, Payload>>any())).thenAnswer(inv ->
                CompletableFuture.completedFuture(new SendResult<>(inv.<ProducerRecord<String, Payload>>getArgument(0), null)));
        producer = new BaseKafkaProducer<>(
                template, p -> "key-" + p.id, new IdentityAvroDtoMapper<>(), Payload.class, Payload.class,
                new ObjectMapper(), new FixedViewClassType(null, TOPIC)) {
        };
    }

    @Test
    @DisplayName("with a load id, a deleted record carries FLAGS then load_id and a normal record carries load_id only")
    void withLoadId() {
        List<ProducerRecord<String, Payload>> records = sendDeletedThenNormal(4711L);

        Header[] deleted = records.get(0).headers().toArray();
        assertEquals(List.of(FLAGS, LOAD_ID), keys(deleted), "record 0 header keys");
        assertArrayEquals(DELETED_BYTES, deleted[0].value(), "record 0 header FLAGS");
        assertArrayEquals(LOAD_ID_4711_BYTES, deleted[1].value(), "record 0 header load_id");

        Header[] normal = records.get(1).headers().toArray();
        assertEquals(List.of(LOAD_ID), keys(normal), "record 1 header keys");
        assertArrayEquals(LOAD_ID_4711_BYTES, normal[0].value(), "record 1 header load_id");
    }

    @Test
    @DisplayName("without a load id, a deleted record carries FLAGS only and a normal record carries no header")
    void withoutLoadId() {
        List<ProducerRecord<String, Payload>> records = sendDeletedThenNormal(null);

        Header[] deleted = records.get(0).headers().toArray();
        assertEquals(List.of(FLAGS), keys(deleted), "record 0 header keys");
        assertArrayEquals(DELETED_BYTES, deleted[0].value(), "record 0 header FLAGS");

        Header[] normal = records.get(1).headers().toArray();
        assertEquals(List.of(), keys(normal), "record 1 header keys");
    }

    private List<ProducerRecord<String, Payload>> sendDeletedThenNormal(Long loadId) {
        KafkaBatchSender<String, Payload, Payload> sender = new KafkaBatchSender<>(producer, 10, loadId);
        sender.add(payload("deleted"), true);
        sender.add(payload("normal"), false);
        assertEquals(2L, sender.finish(), "records added");

        @SuppressWarnings("unchecked")
        ArgumentCaptor<ProducerRecord<String, Payload>> captor = ArgumentCaptor.forClass(ProducerRecord.class);
        verify(template, times(2)).send(captor.capture());
        List<ProducerRecord<String, Payload>> records = captor.getAllValues();
        assertEquals("key-deleted", records.get(0).key(), "record 0 key");
        assertEquals("key-normal", records.get(1).key(), "record 1 key");
        return records;
    }

    private static Payload payload(String id) {
        Payload payload = new Payload();
        payload.id = id;
        return payload;
    }

    private static List<String> keys(Header[] headers) {
        return Arrays.stream(headers).map(Header::key).toList();
    }
}
