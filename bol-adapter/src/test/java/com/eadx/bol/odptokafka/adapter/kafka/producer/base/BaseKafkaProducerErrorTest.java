package com.eadx.bol.odptokafka.adapter.kafka.producer.base;

import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import com.eadx.bol.odptokafka.common.exception.BolRuntimeException;
import com.eadx.bol.odptokafka.adapter.common.FixedViewClassType;
import com.eadx.bol.odptokafka.adapter.table.TableDefinition;
import com.eadx.bol.odptokafka.adapter.mapper.base.AvroDtoMapper;
import com.eadx.bol.odptokafka.adapter.mapper.base.IdentityAvroDtoMapper;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentMatchers;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * Pins that a failed send through {@link BaseKafkaProducer} is passed on, not logged: the future fails with a
 * {@link CompletionException} that carries the send failure, and the caller that handles it reports it.
 */
class BaseKafkaProducerErrorTest {

    private static final String TOPIC = "pin-topic";

    private final Logger producerLogger = (Logger) LoggerFactory.getLogger(BaseKafkaProducer.class);
    private final ListAppender<ILoggingEvent> appender = new ListAppender<>();

    /** Payload sent as the record value through {@code sendAvro(key, avro)}. */
    public static class Payload {
        public String id;
    }

    @BeforeEach
    void attachAppender() {
        appender.start();
        producerLogger.addAppender(appender);
    }

    @AfterEach
    void detachAppender() {
        producerLogger.detachAppender(appender);
        appender.stop();
    }

    @Test
    @DisplayName("a failed send is passed on with its cause and not logged by the producer")
    void failedSendIsPassedOnNotLogged() {
        RuntimeException sendFailure = new RuntimeException("broker unavailable");
        KafkaTemplate<String, Payload> template = mock();
        when(template.send(ArgumentMatchers.<ProducerRecord<String, Payload>>any()))
                .thenReturn(CompletableFuture.failedFuture(sendFailure));
        TableDefinition viewClassType = new FixedViewClassType(null, TOPIC);
        AvroDtoMapper<Payload, Payload> mapper = new IdentityAvroDtoMapper<>();

        BaseKafkaProducer<String, Payload, Payload> producer = new BaseKafkaProducer<>(
                template, p -> "k", mapper, Payload.class, Payload.class, new ObjectMapper(), viewClassType) {
        };

        Payload payload = new Payload();
        payload.id = "1";
        CompletableFuture<SendResult<String, Payload>> future = producer.sendAvro("k", payload);

        CompletionException thrown = assertThrows(CompletionException.class, future::join);
        assertTrue(thrown.getMessage().contains("broker unavailable"), "failure message names the send failure: " + thrown.getMessage());
        BolRuntimeException wrapped = assertInstanceOf(BolRuntimeException.class, thrown.getCause(), "wrapped cause");
        assertSame(sendFailure, wrapped.getCause(), "the send failure is the root cause");
        assertEquals(0, appender.list.size(), "log events of the producer for one failed send");
    }

    @Test
    @DisplayName("a failed send names its topic and key in the failure the caller logs")
    void failedSendNamesTopicAndKey() {
        KafkaTemplate<String, Payload> template = mock();
        when(template.send(ArgumentMatchers.<ProducerRecord<String, Payload>>any()))
                .thenReturn(CompletableFuture.failedFuture(new RuntimeException("broker unavailable")));
        TableDefinition viewClassType = new FixedViewClassType(null, TOPIC);
        AvroDtoMapper<Payload, Payload> mapper = new IdentityAvroDtoMapper<>();

        BaseKafkaProducer<String, Payload, Payload> producer = new BaseKafkaProducer<>(
                template, p -> "k", mapper, Payload.class, Payload.class, new ObjectMapper(), viewClassType) {
        };

        Payload payload = new Payload();
        payload.id = "1";
        CompletionException thrown = assertThrows(CompletionException.class, producer.sendAvro("pin-key", payload)::join);

        assertTrue(thrown.getMessage().contains(TOPIC), "CompletionException message names the topic");
        assertTrue(thrown.getMessage().contains("pin-key"), "CompletionException message names the key");
        // callers that unwrap the CompletionException log its cause, so the cause names topic and key too
        assertTrue(thrown.getCause().getMessage().contains(TOPIC), "cause message names the topic");
        assertTrue(thrown.getCause().getMessage().contains("pin-key"), "cause message names the key");
    }
}
