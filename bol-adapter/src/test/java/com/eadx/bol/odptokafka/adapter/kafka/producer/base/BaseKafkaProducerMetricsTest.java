package com.eadx.bol.odptokafka.adapter.kafka.producer.base;

import com.eadx.bol.odptokafka.adapter.GlobalMeterRegistry;
import com.eadx.bol.odptokafka.adapter.common.FixedViewClassType;
import com.eadx.bol.odptokafka.adapter.table.TableDefinition;
import com.eadx.bol.odptokafka.adapter.mapper.base.AvroDtoMapper;
import com.eadx.bol.odptokafka.adapter.mapper.base.IdentityAvroDtoMapper;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.micrometer.core.instrument.Counter;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.mockito.ArgumentMatchers;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * Proves that a send through {@link BaseKafkaProducer} which the broker (a mocked {@link KafkaTemplate}) fails
 * increments {@code bol.send.failures} for the producer's table in Micrometer's global registry.
 */
class BaseKafkaProducerMetricsTest {

    private static final String TOPIC = "metrics-topic";

    private static final String TABLE = "METRICS_TABLE";

    @RegisterExtension
    final GlobalMeterRegistry meters = new GlobalMeterRegistry();

    /** Payload sent as the record value through {@code sendAvro(key, avro)}. */
    public static class Payload {
        public String id;
    }

    @Test
    @DisplayName("a failed send counts one send failure for its table")
    void failedSendCountsOneSendFailure() {
        failOneSend(new FixedViewClassType(TABLE, TOPIC));

        Counter failures = meters.registry().find("bol.send.failures").tags("table", TABLE).counter();
        assertNotNull(failures, "bol.send.failures table=" + TABLE + ": meter expected");
        assertEquals(1.0, failures.count(), "bol.send.failures table=" + TABLE + " after one failed send");
    }

    @Test
    @DisplayName("a failed send of a view without a table name counts one send failure under table unknown")
    void failedSendOfUnnamedViewCountsUnderUnknown() {
        failOneSend(new FixedViewClassType(null, TOPIC));

        Counter failures = meters.registry().find("bol.send.failures").tags("table", "unknown").counter();
        assertNotNull(failures, "bol.send.failures table=unknown: meter expected");
        assertEquals(1.0, failures.count(), "bol.send.failures table=unknown after one failed send");
    }

    private static void failOneSend(TableDefinition viewClassType) {
        KafkaTemplate<String, Payload> template = mock();
        when(template.send(ArgumentMatchers.<ProducerRecord<String, Payload>>any()))
                .thenReturn(CompletableFuture.failedFuture(new RuntimeException("broker unavailable")));
        AvroDtoMapper<Payload, Payload> mapper = new IdentityAvroDtoMapper<>();

        BaseKafkaProducer<String, Payload, Payload> producer = new BaseKafkaProducer<>(
                template, p -> "k", mapper, Payload.class, Payload.class, new ObjectMapper(), viewClassType) {
        };

        Payload payload = new Payload();
        payload.id = "1";
        CompletableFuture<SendResult<String, Payload>> future = producer.sendAvro("k", payload);

        assertThrows(CompletionException.class, future::join);
    }
}
