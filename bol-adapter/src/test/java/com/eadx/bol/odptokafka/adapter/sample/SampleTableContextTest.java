package com.eadx.bol.odptokafka.adapter.sample;

import com.eadx.bol.odptokafka.adapter.BolGenerated;
import com.eadx.bol.odptokafka.adapter.kafka.producer.base.KafkaProducer;
import com.eadx.bol.odptokafka.adapter.odp.OdpConnector;
import com.eadx.bol.odptokafka.adapter.odp.OdpDataProvider;
import com.eadx.bol.odptokafka.adapter.odp.impl.JcoClientProperties;
import com.eadx.bol.odptokafka.adapter.odp.impl.OdpProperties;
import com.eadx.bol.odptokafka.adapter.service.base.CsvBatchProperties;
import com.eadx.bol.odptokafka.adapter.service.base.OdpService;
import com.eadx.bol.odptokafka.adapter.service.base.ProducerBatchProperties;
import com.eadx.bol.odptokafka.adapter.service.base.SapProperties;
import com.eadx.bol.odptokafka.adapter.table.TableCatalog;
import com.eadx.bol.odptokafka.common.kafka.TableTopicName;
import com.eadx.bol.odptokafka.common.util.BeanNames;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.boot.test.context.assertj.AssertableApplicationContext;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Import;
import org.springframework.core.annotation.AnnotationUtils;
import org.springframework.kafka.core.KafkaTemplate;

import java.util.Arrays;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;

class SampleTableContextTest {

    private static final String TABLE = "C_SALESORGANIZATIONDEX";

    private final ApplicationContextRunner runner = new ApplicationContextRunner()
            .withUserConfiguration(SampleTableConfiguration.class, Boundaries.class)
            .withPropertyValues("jco.client.client=000", "odp.load.lock-wait=PT30M", "kafka.producer.batch.size=1000",
                    "csv.file.batch.size=1000", "sap.package-size-bytes=0", "odp.connection.wait.ms=1000");

    @Test
    void propertyOnPutsTheSampleDefinitionServiceAndProducerIntoTheCatalog() {
        runner.withPropertyValues("bol.sample.enabled=true").run(context -> {
            TableCatalog catalog = context.getBean(TableCatalog.class);
            assertSame(SampleTable.C_SALESORGANIZATIONDEX, catalog.require(TABLE), "definition");
            assertTrue(catalog.service(TABLE).isPresent(), "service in the catalog");
            assertTrue(catalog.producer(TABLE).isPresent(), "producer in the catalog");
            assertEquals(1, context.getBeansOfType(SalesOrganizationDexService.class).size(), "service beans");
        });
    }

    @Test
    void propertyOffLeavesTheSampleOutOfTheCatalog() {
        runner.withPropertyValues("bol.sample.enabled=false").run(SampleTableContextTest::assertNoSample);
    }

    @Test
    void propertyUnsetLeavesTheSampleOutOfTheCatalog() {
        runner.run(SampleTableContextTest::assertNoSample);
    }

    @Test
    void topicNameIsTheTableTopicNameOfTheAvroRecord() {
        String topic = SampleTable.C_SALESORGANIZATIONDEX.getTopicName();
        assertEquals(TableTopicName.of(CSALESORGANIZATIONDEX.getClassSchema().getName(), null), topic, "topic");
        assertEquals("CPT_CSALESORGANIZATIONDEX", topic, "topic literal");
    }

    @Test
    void autoConfigurationImportsTheSampleConfiguration() {
        Import imports = AnnotationUtils.findAnnotation(BolGenerated.class, Import.class);
        assertNotNull(imports, "@Import on BolGenerated");
        assertTrue(Arrays.asList(imports.value()).contains(SampleTableConfiguration.class),
                "SampleTableConfiguration imported");
    }

    private static void assertNoSample(AssertableApplicationContext context) {
        TableCatalog catalog = context.getBean(TableCatalog.class);
        assertTrue(catalog.find(TABLE).isEmpty(), "sample table in the catalog");
        assertTrue(context.getBeansOfType(SalesOrganizationDexService.class).isEmpty(), "service beans");
    }

    /**
     * The boundaries of the sample: the real catalog, mocked Kafka and JCo collaborators, the two JSON
     * mappers and the settings records an ODP service binds, bound from
     * the property values of the runner. A plain class, not a {@code @Configuration}, so that the
     * sample configuration's component scan of this package does not pick it up a second time.
     */
    @EnableConfigurationProperties({JcoClientProperties.class, OdpProperties.class, CsvBatchProperties.class,
            ProducerBatchProperties.class, SapProperties.class})
    static class Boundaries {

        @Bean
        TableCatalog tableCatalog(ObjectProvider<OdpService<String, ?, ?>> services,
                                  ObjectProvider<KafkaProducer<String, ?, ?>> producers) {
            return new TableCatalog(services, producers);
        }

        @Bean
        @SuppressWarnings("unchecked")
        KafkaTemplate<String, CSALESORGANIZATIONDEX> kafkaTemplate() {
            return mock(KafkaTemplate.class);
        }

        @Bean
        OdpDataProvider odpDataProvider() {
            return mock(OdpDataProvider.class);
        }

        @Bean
        OdpConnector odpConnector() {
            return mock();
        }

        @Bean(BeanNames.DEFAULT_MAPPER)
        ObjectMapper defaultMapper() {
            return new ObjectMapper();
        }

        @Bean(BeanNames.SAP_MAPPER)
        ObjectMapper sapMapper() {
            return new ObjectMapper();
        }
    }
}
