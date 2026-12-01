package com.eadx.bol.odptokafka.app.config;

import com.eadx.bol.odptokafka.adapter.kafka.producer.base.MdcPropagatingProducer;
import org.apache.kafka.clients.producer.Producer;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.autoconfigure.kafka.KafkaAutoConfiguration;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.ApplicationContext;
import org.springframework.kafka.core.ProducerFactory;
import org.springframework.kafka.core.ProducerPostProcessor;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;

/**
 * Tests that {@code LoggingContextConfig} makes the Boot auto-configured producer factory wrap each producer it
 * creates in an {@code MdcPropagatingProducer}, and that the factory has no such post-processor without it. An
 * {@code ApplicationContextRunner} with {@code KafkaAutoConfiguration} and no broker; the post-processors are applied
 * to a mocked {@code Producer}.
 */
class LoggingContextConfigTest {

    private final ApplicationContextRunner contextRunner = new ApplicationContextRunner()
            .withPropertyValues("spring.kafka.bootstrap-servers=localhost:1")
            .withConfiguration(AutoConfigurations.of(KafkaAutoConfiguration.class));

    @Test
    @DisplayName("the auto-configured producer factory wraps each producer in an MdcPropagatingProducer")
    void autoConfiguredProducerFactoryWrapsEachProducer() {
        contextRunner.withUserConfiguration(LoggingContextConfig.class).run(context -> {
            assertNull(context.getStartupFailure(), "startup failure");
            List<ProducerPostProcessor<Object, Object>> pps = producerFactory(context).getPostProcessors();
            assertEquals(1, pps.size(), "post-processors of the auto-configured producer factory");

            Producer<Object, Object> raw = stubProducer();
            Producer<Object, Object> wrapped = pps.get(0).apply(raw);
            assertInstanceOf(MdcPropagatingProducer.class, wrapped, "producer after the post-processor");

            wrapped.flush();
            verify(raw).flush();
        });
    }

    @Test
    @DisplayName("without LoggingContextConfig the auto-configured producer factory has no post-processor")
    void withoutLoggingContextConfigNoPostProcessor() {
        contextRunner.run(context -> {
            assertNull(context.getStartupFailure(), "startup failure");
            assertTrue(producerFactory(context).getPostProcessors().isEmpty(),
                    "post-processors of the auto-configured producer factory");
        });
    }

    @SuppressWarnings("unchecked")
    private static ProducerFactory<Object, Object> producerFactory(ApplicationContext context) {
        return context.getBean(ProducerFactory.class);
    }

    @SuppressWarnings("unchecked")
    private static Producer<Object, Object> stubProducer() {
        return mock(Producer.class);
    }
}
