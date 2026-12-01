package com.eadx.bol.odptokafka.app.controller;

import com.eadx.bol.odptokafka.common.configuration.CommonComponentsConfig;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.mock.web.MockMultipartFile;

import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.time.LocalDate;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

import static org.hamcrest.Matchers.containsString;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.multipart;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.content;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

/**
 * L5-05: the CSV import endpoint parses an uploaded file with the real CSV processor and hands
 * its rows to the table's producer in file order; a malformed or empty file is reported.
 */
class CsvImportEndpointTest extends RestSliceTest {

    private static final String IMPORT = "/api/odp/views/" + SAMPLE + "/importCsv";
    /** Column order of the sample table's DTO (its JSON property order). */
    private static final String HEADER =
            "SALESORGANIZATION;SALESORGANIZATIONCURRENCY;COMPANYCODE;INTERCOMPANYBILLINGCUSTOMER\n";
    private static final String KEY = "SALESORGANIZATION";

    private static MockMultipartFile csvFile(String content) {
        return new MockMultipartFile("file", SAMPLE + ".csv", "text/csv",
                content.getBytes(StandardCharsets.UTF_8));
    }

    /** One sample CSV line with the given sales organization. */
    private static String sampleLine(String salesOrganization) {
        return salesOrganization + ";EUR;C100;B1\n";
    }

    @Test
    @DisplayName("L5-05 an imported file's rows reach the table's producer in order")
    void rowsReachTheProducerInOrder() throws Exception {
        List<String> groups = List.of("S1", "S2", "S3");
        StringBuilder csv = new StringBuilder(HEADER);
        groups.forEach(group -> csv.append(sampleLine(group)));

        mvc.perform(authorized(multipart(IMPORT).file(csvFile(csv.toString()))))
                .andExpect(status().isOk())
                .andExpect(content().string(""));

        ArgumentCaptor<List<Object>> chunks = ArgumentCaptor.captor();
        // three rows at the slice's batch size of 2: one chunk of 2, one of 1
        verify(sampleProducer, times(2)).sendBatch(chunks.capture(), anyList(), isNull());
        verify(secondProducer, never()).sendBatch(anyList(), anyList(), any());
        List<Object> rows = chunks.getAllValues().stream().<Object>flatMap(List::stream).toList();
        assertEquals(groups.size(), rows.size(), SAMPLE + " rows handed to the producer");
        ObjectMapper json = new ObjectMapper();
        for (int i = 0; i < groups.size(); i++) {
            Map<?, ?> row = json.convertValue(rows.get(i), Map.class);
            assertEquals(groups.get(i), row.get(KEY), SAMPLE + " row " + i + " field " + KEY);
        }
    }

    @Test
    @DisplayName("CSV import to a table name padded with blanks reaches the table's producer")
    void paddedTableNameReachesTheProducer() throws Exception {
        List<String> groups = List.of("S1", "S2", "S3");
        StringBuilder csv = new StringBuilder(HEADER);
        groups.forEach(group -> csv.append(sampleLine(group)));

        // MockMvc encodes the URI variable, so the request path is /api/odp/tables/%20<table>%20/records
        mvc.perform(authorized(multipart("/api/odp/tables/{tableName}/records", " " + SAMPLE + " ")
                        .file(csvFile(csv.toString()))))
                .andExpect(status().isOk());

        ArgumentCaptor<List<Object>> chunks = ArgumentCaptor.captor();
        // three rows at the slice's batch size of 2: one chunk of 2, one of 1
        verify(sampleProducer, times(2)).sendBatch(chunks.capture(), anyList(), isNull());
        verify(secondProducer, never()).sendBatch(anyList(), anyList(), any());
        List<Object> rows = chunks.getAllValues().stream().<Object>flatMap(List::stream).toList();
        assertEquals(groups.size(), rows.size(), SAMPLE + " rows handed to the producer");
        ObjectMapper json = new ObjectMapper();
        for (int i = 0; i < groups.size(); i++) {
            Map<?, ?> row = json.convertValue(rows.get(i), Map.class);
            assertEquals(groups.get(i), row.get(KEY), SAMPLE + " row " + i + " field " + KEY);
        }
    }

    @Test
    @DisplayName("CSV import of 5 rows at batch size 2 sends chunks of 2, 2 and 1")
    void importSendsChunksOfTheBatchSize() throws Exception {
        List<String> groups = List.of("S1", "S2", "S3", "S4", "S5");
        StringBuilder csv = new StringBuilder(HEADER);
        groups.forEach(group -> csv.append(sampleLine(group)));

        mvc.perform(authorized(multipart(IMPORT).file(csvFile(csv.toString()))))
                .andExpect(status().isOk());

        ArgumentCaptor<List<Object>> chunks = ArgumentCaptor.captor();
        verify(sampleProducer, times(3)).sendBatch(chunks.capture(), anyList(), isNull());
        assertEquals(List.of(2, 2, 1), chunks.getAllValues().stream().map(List::size).toList(),
                SAMPLE + " chunk sizes handed to the producer");
        ObjectMapper json = new ObjectMapper();
        List<Object> sent = chunks.getAllValues().stream().<Object>flatMap(List::stream).toList();
        for (int i = 0; i < groups.size(); i++) {
            Map<?, ?> row = json.convertValue(sent.get(i), Map.class);
            assertEquals(groups.get(i), row.get(KEY), SAMPLE + " row " + i + " field " + KEY);
        }
    }

    @Test
    @DisplayName("L5-05 a malformed file is reported with 400")
    void malformedFileIsReported() throws Exception {
        String csv = HEADER
                + sampleLine("S1")
                + "S2;EUR;C100;B1;one field too many\n";

        mvc.perform(authorized(multipart(IMPORT).file(csvFile(csv))))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.message").isNotEmpty());

        verify(sampleProducer, never()).sendBatch(anyList(), anyList(), any());
        verify(secondProducer, never()).sendBatch(anyList(), anyList(), any());
    }

    @Test
    @DisplayName("L5-05 an empty file is reported with 400")
    void emptyFileIsReported() throws Exception {
        mvc.perform(authorized(multipart(IMPORT).file(csvFile(""))))
                .andExpect(status().isBadRequest());

        verify(sampleProducer, never()).sendBatch(anyList(), anyList(), any());
        verify(secondProducer, never()).sendBatch(anyList(), anyList(), any());
    }

    @Test
    @DisplayName("L5-05 an upload whose stream cannot be read is reported with 400 and the read failure")
    void unreadableStreamIsReported() throws Exception {
        MockMultipartFile unreadable = new MockMultipartFile("file", SAMPLE + ".csv", "text/csv",
                HEADER.getBytes(StandardCharsets.UTF_8)) {
            @Override
            public InputStream getInputStream() throws IOException {
                throw new IOException("stream cannot be read");
            }
        };

        mvc.perform(authorized(multipart(IMPORT).file(unreadable)))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.message").value(containsString("stream cannot be read")));

        verify(sampleProducer, never()).sendBatch(anyList(), anyList(), any());
    }

    @Test
    @DisplayName("L5-05 a row with SAP yyyyMMdd dates and a trailing-minus integer is imported with the values the ODP path gives")
    void sapFormatsLoadAsOverOdp() throws Exception {
        // Column order of the test table's DTO (its JSON property order).
        List<String> columns = List.of("ID", "DUEDATE", "LEVEL", "CHANGEDON");
        List<String> values = List.of("R1", "20240131", "3-", "20231215");
        String csv = String.join(";", columns) + "\n" + String.join(";", values) + "\n";
        MockMultipartFile file = new MockMultipartFile("file", DATED + ".csv", "text/csv",
                csv.getBytes(StandardCharsets.UTF_8));

        mvc.perform(authorized(multipart("/api/odp/views/" + DATED + "/importCsv").file(file)))
                .andExpect(status().isOk());

        ArgumentCaptor<List<Object>> rows = ArgumentCaptor.captor();
        verify(datedProducer, times(1)).sendBatch(rows.capture(), anyList(), isNull());
        verify(sampleProducer, never()).sendBatch(anyList(), anyList(), any());
        verify(secondProducer, never()).sendBatch(anyList(), anyList(), any());
        assertEquals(1, rows.getValue().size(), DATED + " rows handed to the producer");
        RouteDatedRow row = (RouteDatedRow) rows.getValue().get(0);

        Map<String, String> odpRow = new LinkedHashMap<>();
        for (int i = 0; i < columns.size(); i++) {
            odpRow.put(columns.get(i), values.get(i));
        }
        RouteDatedRow overOdp = new CommonComponentsConfig().sapObjectMapper().convertValue(odpRow, RouteDatedRow.class);

        assertEquals(LocalDate.of(2024, 1, 31), row.getDueDate(), DATED + " row 0 field DUEDATE");
        assertEquals(LocalDate.of(2023, 12, 15), row.getChangedOn(), DATED + " row 0 field CHANGEDON");
        assertEquals(Integer.valueOf(-3), row.getLevel(), DATED + " row 0 field LEVEL");
        assertEquals(overOdp.getDueDate(), row.getDueDate(), DATED + " row 0 field DUEDATE as over ODP");
        assertEquals(overOdp.getChangedOn(), row.getChangedOn(), DATED + " row 0 field CHANGEDON as over ODP");
        assertEquals(overOdp.getLevel(), row.getLevel(), DATED + " row 0 field LEVEL as over ODP");
    }

    /** Column order of the flagged test table's DTO (its JSON property order); PRIMARYFLAG is its one SAP flag. */
    private static final List<String> FLAGGED_COLUMNS = List.of("ID", "PRIMARYFLAG", "NOTE");
    private static final String FLAG = "PRIMARYFLAG";

    /** One flagged-table CSV line with the given flag cell. */
    private static List<String> flaggedValues(String flag) {
        return List.of("R1", flag, "N1");
    }

    private static MockMultipartFile flaggedFile(List<List<String>> rows) {
        StringBuilder csv = new StringBuilder(String.join(";", FLAGGED_COLUMNS)).append('\n');
        rows.forEach(row -> csv.append(String.join(";", row)).append('\n'));
        return new MockMultipartFile("file", FLAGGED + ".csv", "text/csv",
                csv.toString().getBytes(StandardCharsets.UTF_8));
    }

    @Test
    @DisplayName("L5-05 an empty SAP flag imports as null and X as true, as over ODP")
    void sapFlagsLoadAsOverOdp() throws Exception {
        mvc.perform(authorized(multipart("/api/odp/views/" + FLAGGED + "/importCsv")
                        .file(flaggedFile(List.of(flaggedValues(""), flaggedValues("X"))))))
                .andExpect(status().isOk());

        ArgumentCaptor<List<Object>> rows = ArgumentCaptor.captor();
        verify(flaggedProducer, times(1)).sendBatch(rows.capture(), anyList(), isNull());
        assertEquals(2, rows.getValue().size(), FLAGGED + " rows handed to the producer");
        RouteFlaggedRow blank = (RouteFlaggedRow) rows.getValue().get(0);
        RouteFlaggedRow flagged = (RouteFlaggedRow) rows.getValue().get(1);

        // over ODP an initial flag is an omitted cell: the row map has no flag
        Map<String, String> odpRow = new LinkedHashMap<>();
        List<String> values = flaggedValues("");
        for (int i = 0; i < FLAGGED_COLUMNS.size(); i++) {
            if (!FLAG.equals(FLAGGED_COLUMNS.get(i))) {
                odpRow.put(FLAGGED_COLUMNS.get(i), values.get(i));
            }
        }
        RouteFlaggedRow overOdp = new CommonComponentsConfig().sapObjectMapper()
                .convertValue(odpRow, RouteFlaggedRow.class);

        assertNull(blank.getPrimaryFlag(), FLAGGED + " row 0 field " + FLAG);
        assertEquals(overOdp.getPrimaryFlag(), blank.getPrimaryFlag(), FLAGGED + " row 0 field " + FLAG + " as over ODP");
        assertEquals(Boolean.TRUE, flagged.getPrimaryFlag(), FLAGGED + " row 1 field " + FLAG);
    }

    @Test
    @DisplayName("L5-05 a SAP flag other than X or blank is rejected with 400 naming the field")
    void otherSapFlagValueIsRejected() throws Exception {
        mvc.perform(authorized(multipart("/api/odp/views/" + FLAGGED + "/importCsv")
                        .file(flaggedFile(List.of(flaggedValues("0"))))))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.message").value(containsString(FLAG)))
                .andExpect(jsonPath("$.message").value(containsString("'0'")));

        verify(flaggedProducer, never()).sendBatch(anyList(), anyList(), any());
    }

    @Test
    @DisplayName("L5-05 an upload naming a table without a producer is rejected with 400 before the file is read")
    void tableWithoutProducerIsRejectedBeforeParsing() throws Exception {
        AtomicInteger streamOpened = new AtomicInteger();
        MockMultipartFile counted = new MockMultipartFile("file", "ZROUTE_UNKNOWN.csv", "text/csv",
                "ID\n".getBytes(StandardCharsets.UTF_8)) {
            @Override
            public InputStream getInputStream() throws IOException {
                streamOpened.incrementAndGet();
                throw new IOException("stream cannot be read");
            }
        };

        mvc.perform(authorized(multipart("/api/odp/views/ZROUTE_UNKNOWN/importCsv").file(counted)))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.message").value(containsString("Invalid view name")));

        assertEquals(0, streamOpened.get(), "input stream opened for table without producer");
        verify(sampleProducer, never()).sendBatch(anyList(), anyList(), any());
        verify(secondProducer, never()).sendBatch(anyList(), anyList(), any());
        verify(datedProducer, never()).sendBatch(anyList(), anyList(), any());
    }
}
