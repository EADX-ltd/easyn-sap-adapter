package com.eadx.bol.odptokafka.adapter.service.base;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import com.eadx.bol.odptokafka.adapter.common.FixedViewClassType;
import com.eadx.bol.odptokafka.adapter.kafka.producer.base.BaseKafkaProducer;
import com.eadx.bol.odptokafka.adapter.mapper.base.IdentityAvroDtoMapper;
import com.eadx.bol.odptokafka.adapter.tasks.base.BaseSchedulerTask;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentMatchers;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.core.KafkaTemplate;

import java.util.List;
import java.util.OptionalLong;
import java.util.concurrent.CompletableFuture;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * The one log line of a Kafka send that fails during a load names the record's topic and key. A delta load runs
 * through {@link BaseSchedulerTask#executeDeltaLoad()} over a {@link FakeOdpService} whose load sends one row through
 * a {@link KafkaBatchSender} and a real {@link BaseKafkaProducer}; the mocked {@link KafkaTemplate} (the Kafka
 * boundary) answers a failed future. The line is read from a logback appender on the logger of
 * {@link BaseSchedulerTask}, the caller that handles the failed load.
 */
class FailedSendLogLineTest {

    private static final String TABLE = "TABF";
    private static final String TOPIC = "f1-send-topic";
    private static final String KEY = "f1-send-key";

    private final Logger taskLogger = (Logger) LoggerFactory.getLogger(BaseSchedulerTask.class);
    private final ListAppender<ILoggingEvent> appender = new ListAppender<>();

    /** Row sent as DTO and Avro record alike; its id is the record key. */
    public static class Row {
        public String id;
    }

    @BeforeEach
    void attachAppender() {
        appender.start();
        taskLogger.addAppender(appender);
    }

    @AfterEach
    void detachAppender() {
        taskLogger.detachAppender(appender);
        appender.stop();
    }

    @Test
    @DisplayName("a failed send during a delta load is logged once, naming topic and key")
    void failedSendDuringLoadLogsTopicAndKey() {
        KafkaTemplate<String, Row> template = mock();
        when(template.send(ArgumentMatchers.<ProducerRecord<String, Row>>any()))
                .thenReturn(CompletableFuture.failedFuture(new RuntimeException("broker unavailable")));
        BaseKafkaProducer<String, Row, Row> producer = new BaseKafkaProducer<>(template, row -> row.id,
                new IdentityAvroDtoMapper<>(), Row.class, Row.class, new ObjectMapper(),
                new FixedViewClassType(TABLE, TOPIC)) {
        };
        FakeOdpService<String, Row, Row> service = FakeOdpService.<String, Row, Row>named(TABLE)
                .withTryLoad(() -> {
                    KafkaBatchSender<String, Row, Row> sender = new KafkaBatchSender<>(producer, 10, 42L);
                    Row row = new Row();
                    row.id = KEY;
                    sender.add(row, false);
                    return OptionalLong.of(sender.finish());
                });
        BaseSchedulerTask<String, Row, Row> task = new BaseSchedulerTask<String, Row, Row>(service, true, List.of("")) {
        };

        task.executeDeltaLoad();

        List<ILoggingEvent> errors = appender.list.stream()
                .filter(event -> event.getLevel() == Level.ERROR)
                .toList();
        assertEquals(1, errors.size(), "ERROR events of the BaseSchedulerTask logger for one failed load");
        String message = errors.get(0).getFormattedMessage();
        assertTrue(message.contains(TOPIC), "BaseSchedulerTask ERROR message names the topic");
        assertTrue(message.contains(KEY), "BaseSchedulerTask ERROR message names the key");
        assertNotNull(errors.get(0).getThrowableProxy(), "BaseSchedulerTask ERROR event carries the cause");
    }
}
