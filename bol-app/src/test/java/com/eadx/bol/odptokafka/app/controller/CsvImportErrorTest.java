package com.eadx.bol.odptokafka.app.controller;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.http.MediaType;
import org.springframework.mock.web.MockMultipartFile;

import java.nio.charset.StandardCharsets;

import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.not;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.multipart;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.content;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

/**
 * The CSV import answers 400 only for a file that cannot be read or parsed; any other
 * failure while processing the file reaches the global error handler and answers 500.
 */
class CsvImportErrorTest extends RestSliceTest {

    private static final String SAMPLE_IMPORT = "/api/odp/views/" + SAMPLE + "/importCsv";
    private static final String DATED_IMPORT = "/api/odp/views/" + DATED + "/importCsv";
    /** Column order of the sample table's DTO (its JSON property order). */
    private static final String SAMPLE_HEADER =
            "SALESORGANIZATION;SALESORGANIZATIONCURRENCY;COMPANYCODE;INTERCOMPANYBILLINGCUSTOMER\n";
    /** Column order of the dated test table's DTO ({@link RouteDatedRow}); LEVEL is an integer field. */
    private static final String DATED_HEADER = "ID;DUEDATE;LEVEL;CHANGEDON\n";

    private static MockMultipartFile csvFile(String name, String content) {
        return new MockMultipartFile("file", name, "text/csv", content.getBytes(StandardCharsets.UTF_8));
    }

    @Test
    @DisplayName("a CSV import whose send to Kafka throws IllegalStateException answers 500 quoting none of it")
    void processingFailureAnswers500() throws Exception {
        when(sampleProducer.sendBatch(anyList(), anyList(), any()))
                .thenThrow(new IllegalStateException("send broke in this test"));

        mvc.perform(authorized(multipart(SAMPLE_IMPORT)
                        .file(csvFile(SAMPLE + ".csv", SAMPLE_HEADER + "1010;EUR;1010;C1\n"))))
                .andExpect(status().isInternalServerError())
                .andExpect(content().contentTypeCompatibleWith(MediaType.APPLICATION_PROBLEM_JSON))
                .andExpect(jsonPath("$.message").value("Unexpected error"))
                .andExpect(content().string(not(containsString("send broke in this test"))));
    }

    @Test
    @DisplayName("a malformed CSV import answers 400")
    void malformedCsvAnswers400() throws Exception {
        String row = "R1;20240131;not-a-number;20231215\n";

        mvc.perform(authorized(multipart(DATED_IMPORT).file(csvFile(DATED + ".csv", DATED_HEADER + row))))
                .andExpect(status().isBadRequest());

        verify(datedProducer, never()).sendBatch(anyList(), anyList(), any());
    }
}
