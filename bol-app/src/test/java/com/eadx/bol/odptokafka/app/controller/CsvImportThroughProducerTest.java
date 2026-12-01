package com.eadx.bol.odptokafka.app.controller;

import com.eadx.bol.odptokafka.common.configuration.CommonComponentsConfig;
import com.eadx.bol.odptokafka.adapter.sample.CSALESORGANIZATIONDEX;
import com.eadx.bol.odptokafka.adapter.sample.SalesOrganizationDexKeyExtractor;
import com.eadx.bol.odptokafka.adapter.sample.SalesOrganizationDexMapperImpl;
import com.eadx.bol.odptokafka.adapter.sample.SalesOrganizationDexProducer;
import org.apache.avro.Schema;
import org.apache.avro.generic.GenericRecord;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.errors.TimeoutException;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.ArgumentMatchers;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.boot.test.mock.mockito.MockBean;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Import;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.mock.web.MockMultipartFile;

import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.concurrent.CompletableFuture;

import static org.hamcrest.Matchers.allOf;
import static org.hamcrest.Matchers.containsString;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.clearInvocations;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.multipart;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

/**
 * The CSV import reaches Kafka through the sample table's real producer. Only the
 * {@link KafkaTemplate} (the broker boundary) is a double; the controller, the CSV processor, the
 * sample's mapper, key extractor and producer are the product's.
 */
@Import(CsvImportThroughProducerTest.RealProducer.class)
class CsvImportThroughProducerTest extends RestSliceTest {

    private static final String IMPORT = "/api/odp/views/" + SAMPLE + "/importCsv";
    /** Column order of the sample table's DTO (its JSON property order). */
    private static final String HEADER =
            "SALESORGANIZATION;SALESORGANIZATIONCURRENCY;COMPANYCODE;INTERCOMPANYBILLINGCUSTOMER\n";
    /** The key field as the sample's Avro schema names it. */
    private static final String KEY = "SALESORGANIZATION";

    /** The sample table's producer, built as Spring builds it, over the mocked template. */
    @TestConfiguration
    static class RealProducer {
        @Bean
        @SuppressWarnings("unchecked")
        SalesOrganizationDexProducer realSampleProducer(KafkaTemplate<String, Object> template) {
            return new SalesOrganizationDexProducer(
                    (KafkaTemplate<String, CSALESORGANIZATIONDEX>) (KafkaTemplate<?, ?>) template,
                    new SalesOrganizationDexKeyExtractor(), new SalesOrganizationDexMapperImpl(),
                    new CommonComponentsConfig().objectMapper());
        }
    }

    @MockBean
    private KafkaTemplate<String, Object> kafkaTemplate;

    private static MockMultipartFile csvFile(String content) {
        return new MockMultipartFile("file", SAMPLE + ".csv", "text/csv",
                content.getBytes(StandardCharsets.UTF_8));
    }

    @BeforeEach
    void realProducerAnswersForTheSample() {
        // the context's start-up calls the template's lifecycle callback once; only the import's calls count
        clearInvocations((Object) kafkaTemplate);
        when(kafkaTemplate.send(ArgumentMatchers.<ProducerRecord<String, Object>>any())).thenAnswer(inv -> CompletableFuture.completedFuture(
                new SendResult<>(inv.<ProducerRecord<String, Object>>getArgument(0), null)));
    }

    @Test
    @DisplayName("an imported file reaches the topic through the real producer as exactly its rows, without headers")
    void rowsReachTheTopicWithoutHeaders() throws Exception {
        List<String> groups = List.of("S1", "S2");
        StringBuilder csv = new StringBuilder(HEADER);
        groups.forEach(group -> csv.append(group).append(";EUR;C100;B1\n"));

        mvc.perform(authorized(multipart(IMPORT).file(csvFile(csv.toString()))))
                .andExpect(status().isOk());

        ArgumentCaptor<ProducerRecord<String, Object>> records = ArgumentCaptor.captor();
        verify(kafkaTemplate, times(groups.size())).send(records.capture());
        verify(kafkaTemplate, never()).send(anyString(), any(), any());
        verify(sampleProducer, never()).sendBatch(anyList(), anyList(), any());
        for (int i = 0; i < groups.size(); i++) {
            String where = SAMPLE + " row " + i + " field " + KEY;
            ProducerRecord<String, Object> sent = records.getAllValues().get(i);
            assertEquals(0, sent.headers().toArray().length, SAMPLE + " row " + i + ": headers");
            GenericRecord value = assertInstanceOf(GenericRecord.class, sent.value(), SAMPLE + " row " + i);
            Schema.Field field = value.getSchema().getField(KEY);
            assertNotNull(field, where + ": not in the Avro schema");
            assertEquals(groups.get(i), String.valueOf(value.get(field.pos())), where);
        }
    }

    @Test
    @DisplayName("a file with a header and no rows answers 200 and sends nothing")
    void headerOnlyFileSendsNothing() throws Exception {
        mvc.perform(authorized(multipart(IMPORT).file(csvFile(HEADER))))
                .andExpect(status().isOk());

        verifyNoInteractions(kafkaTemplate);
        verify(sampleProducer, never()).sendBatch(anyList(), anyList(), any());
    }

    @Test
    @DisplayName("a file whose Kafka send fails answers 503 naming the table and the failure")
    void failedSendAnswers503() throws Exception {
        // doReturn: re-stubbing through when(...) would run the class's success answer with null arguments
        doReturn(CompletableFuture.failedFuture(new TimeoutException("broker unreachable")))
                .when(kafkaTemplate).send(ArgumentMatchers.<ProducerRecord<String, Object>>any());

        mvc.perform(authorized(multipart(IMPORT).file(csvFile(HEADER + "S1;EUR;C100;B1\n"))))
                .andExpect(status().isServiceUnavailable())
                .andExpect(jsonPath("$.message").value(allOf(containsString(SAMPLE), containsString("Kafka"))));
    }
}
