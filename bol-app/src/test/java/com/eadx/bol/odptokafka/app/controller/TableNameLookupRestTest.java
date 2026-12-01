package com.eadx.bol.odptokafka.app.controller;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.mock.web.MockHttpServletResponse;
import org.springframework.mock.web.MockMultipartFile;
import org.springframework.test.web.servlet.request.MockHttpServletRequestBuilder;

import java.nio.charset.StandardCharsets;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.multipart;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

/**
 * A table name in a REST path is looked up through the table catalog: a name that differs from a known table only in
 * case or surrounding blanks answers as the exact name does, on the service path, the producer path and the
 * maintenance reset; a name that is no table keeps its 400 answer.
 */
class TableNameLookupRestTest extends RestSliceTest {

    /** A record count of the slice's own choosing, answered by the sample service double. */
    private static final long COUNT = 42L;

    /** Column order of the dated test table's DTO ({@link RouteDatedRow}), with one row. */
    private static final String DATED_CSV = "ID;DUEDATE;LEVEL;CHANGEDON\n"
            + "R1;20240131;3-;20231215\n";

    private MockHttpServletResponse answer(MockHttpServletRequestBuilder request) throws Exception {
        return mvc.perform(request).andReturn().getResponse();
    }

    private static MockMultipartFile datedFile() {
        return new MockMultipartFile("file", DATED + ".csv", "text/csv", DATED_CSV.getBytes(StandardCharsets.UTF_8));
    }

    @ParameterizedTest(name = "record count of ''{0}'' answers as for the sample table")
    @ValueSource(strings = {"c_salesorganizationdex", " C_SALESORGANIZATIONDEX ", "c_SalesOrganizationDex"})
    @DisplayName("the record count of a table named in another case or with blanks answers as for the exact name")
    void recordCountIgnoresCaseAndBlanks(String spelling) throws Exception {
        when(sampleService.getSapRecordCount(null, null, null)).thenReturn(COUNT);

        MockHttpServletResponse exact = answer(asReader(get("/api/odp/tables/{t}/record-count", SAMPLE)));
        MockHttpServletResponse spelled = answer(asReader(get("/api/odp/tables/{t}/record-count", spelling)));

        assertEquals(200, exact.getStatus(), "GET record-count of " + SAMPLE + ": status");
        assertEquals(exact.getStatus(), spelled.getStatus(), "GET record-count of '" + spelling + "': status");
        assertEquals(exact.getContentAsString(), spelled.getContentAsString(),
                "GET record-count of '" + spelling + "': body");
    }

    @Test
    @DisplayName("a CSV import to a producer-only table named in lower case answers as for the exact name")
    void csvImportIgnoresCase() throws Exception {
        MockHttpServletResponse exact = answer(authorized(multipart("/api/odp/tables/{t}/records", DATED)
                .file(datedFile())));
        MockHttpServletResponse spelled = answer(authorized(multipart("/api/odp/tables/{t}/records", "zroute_dated")
                .file(datedFile())));

        assertEquals(200, exact.getStatus(), "POST records of " + DATED + ": status");
        assertEquals(exact.getStatus(), spelled.getStatus(), "POST records of 'zroute_dated': status");
        assertEquals(exact.getContentAsString(), spelled.getContentAsString(), "POST records of 'zroute_dated': body");
        verify(datedProducer, times(2)).sendBatch(anyList(), anyList(), isNull());
    }

    @Test
    @DisplayName("the maintenance reset of a table named in lower case resets that table")
    void maintenanceResetIgnoresCase() throws Exception {
        MockHttpServletResponse exact = answer(authorized(post("/api/odp/maintenance/views/{t}/reset", SECOND)));
        MockHttpServletResponse spelled =
                answer(authorized(post("/api/odp/maintenance/views/{t}/reset", "zroute_second")));

        assertEquals(exact.getStatus(), spelled.getStatus(), "POST maintenance reset of 'zroute_second': status");
        verify(secondService, times(2)).resetDelta();
    }

    @Test
    @DisplayName("a name that is no table keeps the 400 answers of the controller and the maintenance service")
    void unknownTableKeepsItsAnswer() throws Exception {
        mvc.perform(asReader(get("/api/odp/tables/{t}/record-count", "T999")))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.message").value("Invalid view name: T999"));
        mvc.perform(authorized(multipart("/api/odp/tables/{t}/records", "T999").file(datedFile())))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.message").value("Invalid view name: T999"));
        mvc.perform(authorized(post("/api/odp/maintenance/views/{t}/reset", "T999")))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.message").value("Invalid table name: T999"));
        verify(datedProducer, never()).sendBatch(anyList(), anyList(), any());
        verify(secondService, never()).resetDelta();
    }
}
