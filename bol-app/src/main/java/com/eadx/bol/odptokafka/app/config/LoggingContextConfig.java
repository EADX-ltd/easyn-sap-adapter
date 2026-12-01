package com.eadx.bol.odptokafka.app.config;

import com.eadx.bol.odptokafka.adapter.kafka.producer.base.MdcPropagatingProducer;
import org.springframework.boot.autoconfigure.kafka.DefaultKafkaProducerFactoryCustomizer;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/**
 * Carries the logging context of a load onto the Kafka producer's I/O thread: every producer the auto-configured
 * factory creates is wrapped in an {@link MdcPropagatingProducer}, so the template's send-failure line carries the
 * load's {@code table} and {@code loadId}.
 */
@Configuration
class LoggingContextConfig {

    /**
     * Wraps each producer of the auto-configured producer factory in an {@link MdcPropagatingProducer}.
     *
     * @return the customizer of the producer factory
     */
    @Bean
    public DefaultKafkaProducerFactoryCustomizer mdcPropagatingProducerCustomizer() {
        return factory -> factory.addPostProcessor(MdcPropagatingProducer::new);
    }
}
