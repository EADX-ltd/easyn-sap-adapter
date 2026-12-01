package com.eadx.bol.odptokafka.app.replay;

import com.eadx.bol.odptokafka.adapter.odp.OdpDataProvider;
import com.eadx.bol.odptokafka.adapter.service.base.AbstractOdpService;
import org.springframework.kafka.core.KafkaTemplate;

import java.util.function.UnaryOperator;

/**
 * Builds the service of a table the replay rig does not build itself, outside Spring, over the given ODP provider and
 * Kafka template. {@link OdpReplayRig} finds implementations through {@link java.util.ServiceLoader}; an implementation
 * has a public no-argument constructor and is listed under {@code META-INF/services}.
 */
public interface ReplayServiceFactory {

    /** The service a factory built and the topic its producer sends to. */
    record Built(AbstractOdpService<?, ?, ?> service, String topicName) {
    }

    /** Whether this factory builds the service of {@code table}. */
    boolean serves(String table);

    /**
     * The service of {@code table} over {@code provider}, its producer built over {@code kafkaTemplate} and passed
     * through {@code wrapProducer}, its SAP record-count collaborator taken from {@code ports}. The caller binds
     * the settings and attaches the table hook.
     */
    Built build(String table, OdpDataProvider provider, KafkaTemplate<Object, Object> kafkaTemplate,
                UnaryOperator<Object> wrapProducer, OdpReplayRig.Ports ports) throws Exception;
}
