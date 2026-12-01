package com.eadx.bol.odptokafka.app.replay;

import com.eadx.bol.odptokafka.adapter.kafka.producer.base.KafkaProducer;
import com.eadx.bol.odptokafka.adapter.odp.OdpConnector;
import com.eadx.bol.odptokafka.adapter.odp.OdpDataProvider;
import com.eadx.bol.odptokafka.adapter.odp.impl.JcoClientProperties;
import com.eadx.bol.odptokafka.adapter.odp.impl.OdpProperties;
import com.eadx.bol.odptokafka.adapter.sample.CSALESORGANIZATIONDEX;
import com.eadx.bol.odptokafka.adapter.sample.SampleTableConfiguration;
import com.eadx.bol.odptokafka.adapter.service.base.CsvBatchProperties;
import com.eadx.bol.odptokafka.adapter.service.base.OdpService;
import com.eadx.bol.odptokafka.adapter.service.base.ProducerBatchProperties;
import com.eadx.bol.odptokafka.adapter.service.base.SapProperties;
import com.eadx.bol.odptokafka.adapter.table.TableCatalog;
import com.eadx.bol.odptokafka.common.configuration.CommonComponentsConfig;
import com.eadx.bol.odptokafka.common.util.BeanNames;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.annotation.Bean;
import org.springframework.kafka.core.KafkaTemplate;

import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Consumer;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;

/**
 * Replay of the hand-written ODP recording of the sample table through the sample service Spring builds with
 * {@code bol.sample.enabled=true}: JCo is replaced by the recording, Kafka by a collecting template, the SAP record
 * count by a mock; catalog, service, producer, mapper and key extractor run for real.
 */
@ExtendWith(NativeJcoLibrary.class)
class SampleRecordingReplayTest {

    private static final String TABLE = SampleRecording.TABLE;
    /** The topic {@code kafka-topics/create_table_topics.sh} creates for the sample table. */
    private static final String TOPIC = "CPT_CSALESORGANIZATIONDEX";
    private static final String DELETED_KEY = "X902";

    /** The rows of the recording, written by hand: key, then the four fields of the record in avsc order. */
    private static final List<List<String>> EXPECTED = List.of(
            List.of("X901", "X901", "XTS", "Y901", "SMPLCUST01"),
            List.of("X902", "X902", "XTS", "Y902", "SMPLCUST02"),
            List.of("X903", "X903", "XTS", "Y903", "SMPLCUST03"));

    private final ApplicationContextRunner runner = new ApplicationContextRunner()
            .withUserConfiguration(SampleTableConfiguration.class, Boundaries.class)
            .withPropertyValues("bol.sample.enabled=true", "jco.client.client=000", "odp.load.lock-wait=PT30M",
                    "kafka.producer.batch.size=1000", "csv.file.batch.size=1000", "sap.package-size-bytes=0",
                    "odp.connection.wait.ms=1000");

    @Test
    @DisplayName("sample recording loads to sent with the hand-written records")
    void sampleRecordingLoadsToSent() throws Exception {
        load(sent -> {
            assertEquals(EXPECTED.size(), sent.size(), "table " + TABLE + ": records in sent");
            for (int i = 0; i < EXPECTED.size(); i++) {
                List<String> row = EXPECTED.get(i);
                String key = row.get(0);
                ProducerRecord<Object, Object> r = sent.get(i);
                assertEquals(TOPIC, r.topic(), "table " + TABLE + " record " + i + ": topic");
                assertEquals(key, r.key(), "table " + TABLE + " record " + i + ": key");
                CSALESORGANIZATIONDEX value = (CSALESORGANIZATIONDEX) r.value();
                String at = "table " + TABLE + " key " + key + ": ";
                assertEquals(row.get(1), str(value.getSALESORGANIZATION()), at + "SALESORGANIZATION");
                assertEquals(row.get(2), str(value.getSALESORGANIZATIONCURRENCY()), at + "SALESORGANIZATIONCURRENCY");
                assertEquals(row.get(3), str(value.getCOMPANYCODE()), at + "COMPANYCODE");
                assertEquals(row.get(4), str(value.getINTERCOMPANYBILLINGCUSTOMER()), at + "INTERCOMPANYBILLINGCUSTOMER");
            }
        });
    }

    @Test
    @DisplayName("the deleted sample row carries the deleted flag header")
    void deletedSampleRowCarriesDeletedFlag() throws Exception {
        load(sent -> {
            assertEquals(EXPECTED.size(), sent.size(), "table " + TABLE + ": records in sent");
            for (ProducerRecord<Object, Object> r : sent) {
                Map<String, String> headers = OdpReplayVerifier.headers(r);
                String at = "table " + TABLE + " key " + r.key() + ": ";
                if (DELETED_KEY.equals(r.key())) {
                    assertEquals(Set.of("FLAGS"), headers.keySet(), at + "header keys");
                    assertTrue(headers.get("FLAGS").contains("DELETED"), at + "FLAGS header");
                } else {
                    assertTrue(headers.isEmpty(), at + "headers");
                }
            }
        });
    }

    @Test
    @DisplayName("the rig builds the sample service without Spring and sends one record per recorded row")
    void rigBuildsSampleServiceWithoutSpring() throws Exception {
        List<OdpCallRecords.Call> calls = SampleRecording.calls();
        ReplayOdpDataProvider replay = new ReplayOdpDataProvider(calls);
        CollectingKafkaTemplate template = new CollectingKafkaTemplate();
        OdpReplayRig rig = OdpReplayRig.of(SampleRecording.TABLE, replay.provider(),
                OdpReplayRig.recordedPackageSize(calls), template);

        rig.service().resetDelta();
        rig.service().loadBatches(OdpService.ExtractionMode.D);

        assertTrue(rig.service().getError().isEmpty(), "table " + TABLE + ": the load reports an error");
        assertEquals(List.of(), replay.importMismatches(), "table " + TABLE + ": import mismatches");
        assertEquals(TOPIC, rig.topicName(), "table " + TABLE + ": rig topic");
        List<Map<String, String>> rows = OdpCallRecords.rows(calls);
        assertEquals(rows.size(), template.sent.size(), "table " + TABLE + ": records in sent");
        for (int i = 0; i < rows.size(); i++) {
            Map<String, String> row = rows.get(i);
            ProducerRecord<Object, Object> r = template.sent.get(i);
            assertEquals(TOPIC, r.topic(), "table " + TABLE + " record " + i + ": topic");
            assertEquals(row.get("SALESORGANIZATION"), r.key(), "table " + TABLE + " record " + i + ": key");
            String at = "table " + TABLE + " key " + r.key() + ": ";
            CSALESORGANIZATIONDEX value = (CSALESORGANIZATIONDEX) r.value();
            assertEquals(row.get("SALESORGANIZATION"), str(value.getSALESORGANIZATION()), at + "SALESORGANIZATION");
            assertEquals(row.get("SALESORGANIZATIONCURRENCY"), str(value.getSALESORGANIZATIONCURRENCY()),
                    at + "SALESORGANIZATIONCURRENCY");
            assertEquals(row.get("COMPANYCODE"), str(value.getCOMPANYCODE()), at + "COMPANYCODE");
            Map<String, String> headers = OdpReplayVerifier.headers(r);
            if ("D".equals(row.get("ODQ_CHANGEMODE"))) {
                assertTrue(headers.getOrDefault("FLAGS", "").contains("DELETED"), at + "FLAGS header");
            } else {
                assertTrue(headers.isEmpty(), at + "headers");
            }
        }
    }

    /**
     * Starts the sample through Spring over the recording, runs a delta reset and a delta load through the replay rig
     * built from the catalog, checks the load's error and import comparison and hands the sent records to
     * {@code check}.
     */
    private void load(Consumer<List<ProducerRecord<Object, Object>>> check) throws Exception {
        List<OdpCallRecords.Call> calls = SampleRecording.calls();
        ReplayOdpDataProvider replay = new ReplayOdpDataProvider(calls);
        runner.withBean("odpDataProvider", OdpDataProvider.class, replay::provider).run(context -> {
            assertTrue(context.getStartupFailure() == null, "table " + TABLE + ": context start");
            OdpReplayRig rig = OdpReplayRig.ofCatalog(context.getBean(TableCatalog.class), TABLE,
                    context.getBean(CollectingKafkaTemplate.class), OdpReplayRig.recordedPackageSize(calls));

            rig.service().resetDelta();
            rig.service().loadBatches(OdpService.ExtractionMode.D);

            assertTrue(rig.service().getError().isEmpty(), "table " + TABLE + ": the load reports an error");
            assertEquals(List.of(), replay.importMismatches(), "table " + TABLE + ": import mismatches");
            check.accept(rig.template().sent);
        });
    }

    private static String str(CharSequence value) {
        return value == null ? null : value.toString();
    }

    /**
     * The boundaries of the sample: the real catalog, a collecting Kafka template, mocked JCo connector, the
     * product's two JSON mappers and the settings records an ODP service binds. The replay provider is
     * registered by the runner. A plain class, not a {@code @Configuration}, as in the sample's context test.
     */
    @EnableConfigurationProperties({JcoClientProperties.class, OdpProperties.class, CsvBatchProperties.class,
            ProducerBatchProperties.class, SapProperties.class})
    static class Boundaries {

        @Bean
        TableCatalog tableCatalog(ObjectProvider<OdpService<String, ?, ?>> services,
                                  ObjectProvider<KafkaProducer<String, ?, ?>> producers) {
            return new TableCatalog(services, producers);
        }

        /** Raw, so that it matches the sample producer's {@code KafkaTemplate<String, CSALESORGANIZATIONDEX>}. */
        @Bean
        @SuppressWarnings("rawtypes")
        KafkaTemplate kafkaTemplate() {
            return new CollectingKafkaTemplate();
        }

        @Bean
        OdpConnector odpConnector() {
            return mock();
        }

        @Bean(BeanNames.DEFAULT_MAPPER)
        ObjectMapper defaultMapper() {
            return new CommonComponentsConfig().objectMapper();
        }

        @Bean(BeanNames.SAP_MAPPER)
        ObjectMapper sapMapper() {
            return new CommonComponentsConfig().sapObjectMapper();
        }
    }
}
