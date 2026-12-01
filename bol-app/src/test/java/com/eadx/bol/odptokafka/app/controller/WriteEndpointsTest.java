package com.eadx.bol.odptokafka.app.controller;

import com.eadx.bol.odptokafka.adapter.dto.odp.sap.ViewCreationDescription;
import com.eadx.bol.odptokafka.adapter.service.base.OdpService;
import com.eadx.bol.odptokafka.adapter.service.base.TableLockedException;
import com.eadx.bol.odptokafka.common.exception.BolRuntimeException;
import com.eadx.bol.odptokafka.adapter.sample.SalesOrganizationDex;
import com.jayway.jsonpath.JsonPath;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.HttpHeaders;
import org.springframework.mock.web.MockMultipartFile;
import org.springframework.test.web.servlet.MvcResult;

import java.nio.charset.StandardCharsets;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.List;
import java.util.stream.Stream;

import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.anyOf;
import static org.hamcrest.Matchers.everyItem;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.in;
import static org.hamcrest.Matchers.is;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mockingDetails;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.multipart;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.put;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.content;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

/**
 * L5-01, part 2: the load, reset and CSV import endpoints of {@code FullLoadController},
 * {@code MaintenanceController} and {@code CsvController}, and the asynchronous view
 * creation of {@code SapViewController} with its {@code OperationController} status, with the table
 * services and producers as doubles.
 */
class WriteEndpointsTest extends RestSliceTest {

    @Autowired
    FullLoadExecutor fullLoadExecutor;

    @Autowired
    OperationExecutor operationExecutor;

    @Test
    @DisplayName("L5-01 PUT /api/odp/views/{tableName}/fullLoad returns 202 and the status of the queued load")
    void fullLoad() throws Exception {
        MvcResult accepted = mvc.perform(authorized(put("/api/odp/views/" + SAMPLE + "/fullLoad")))
                .andExpect(status().isAccepted())
                .andExpect(jsonPath("$.table").value(SAMPLE))
                .andExpect(jsonPath("$.state").value("QUEUED"))
                .andReturn();

        fullLoadExecutor.completion(JsonPath.read(accepted.getResponse().getContentAsString(), "$.id"))
                .get(5, TimeUnit.SECONDS);
        verify(sampleService).loadBatches(eq(OdpService.ExtractionMode.F), any());
        verify(secondService, never()).loadBatches(any(), any());
    }

    @Test
    @DisplayName("L5-01 POST /api/odp/views/{tableName}/reset returns 200 and an empty body")
    void reset() throws Exception {
        mvc.perform(authorized(post("/api/odp/views/" + SAMPLE + "/reset")))
                .andExpect(status().isOk())
                .andExpect(content().string(""));

        verify(sampleService, times(1)).resetDelta();
        verify(secondService, never()).resetDelta();
    }

    @Test
    @DisplayName("L5-01 POST /api/odp/views/resetAll returns 202 and resets every table once")
    void resetAll() throws Exception {
        MvcResult accepted = mvc.perform(authorized(post("/api/odp/views/resetAll")))
                .andExpect(status().isAccepted())
                .andExpect(jsonPath("$.operation").value("reset-all"))
                .andReturn();

        awaitOperation(accepted);
        verify(sampleService, times(1)).resetDelta();
        verify(secondService, times(1)).resetDelta();
    }

    @Test
    @DisplayName("AC3 POST /api/odp/views/resetAll answers 202 before the resets end and its status reports the outcome")
    void resetAllAnswersBeforeTheResetsEnd() throws Exception {
        CountDownLatch release = new CountDownLatch(1);
        doAnswer(invocation -> release.await(2, TimeUnit.SECONDS)).when(sampleService).resetDelta();

        MvcResult accepted = mvc.perform(authorized(post("/api/odp/views/resetAll")))
                .andExpect(status().isAccepted())
                .andExpect(jsonPath("$.state").value("QUEUED"))
                .andReturn();
        String id = JsonPath.read(accepted.getResponse().getContentAsString(), "$.id");
        assertEquals("http://localhost/api/odp/operations/" + id,
                accepted.getResponse().getHeader(HttpHeaders.LOCATION), "Location of the accepted resetAll");
        assertFalse(operationExecutor.completion(id).isDone(), "resetAll still runs while SAP is slow");
        mvc.perform(authorized(get("/api/odp/operations/" + id)))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.state", in(List.of("QUEUED", "RUNNING"))));

        release.countDown();
        operationExecutor.completion(id).get(5, TimeUnit.SECONDS);
        mvc.perform(authorized(get("/api/odp/operations/" + id)))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.id").value(id))
                .andExpect(jsonPath("$.operation").value("reset-all"))
                .andExpect(jsonPath("$.state").value("DONE"))
                .andExpect(jsonPath("$.outcome").value("2 tables reset"))
                .andExpect(jsonPath("$.tables.length()").value(2))
                .andExpect(jsonPath("$.tables[?(@.table == '" + SAMPLE + "')].state").value("DONE"))
                .andExpect(jsonPath("$.tables[?(@.table == '" + SECOND + "')].state").value("DONE"));
    }

    @Test
    @DisplayName("resetAll whose resets all fail attempts every table and lists each as failed")
    void resetAllFailureNamesTheTable() throws Exception {
        doThrow(new BolRuntimeException("stated reset failure", (Throwable) null)).when(sampleService).resetDelta();
        doThrow(new BolRuntimeException("stated reset failure", (Throwable) null)).when(secondService).resetDelta();

        MvcResult accepted = mvc.perform(authorized(post("/api/odp/views/resetAll")))
                .andExpect(status().isAccepted())
                .andReturn();

        String id = awaitOperation(accepted);
        mvc.perform(authorized(get("/api/odp/operations/" + id)))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.state").value("FAILED"))
                .andExpect(jsonPath("$.cause", anyOf(containsString(SAMPLE), containsString(SECOND))))
                .andExpect(jsonPath("$.cause", containsString("stated reset failure")))
                .andExpect(jsonPath("$.tables.length()").value(2))
                .andExpect(jsonPath("$.tables[*].state", everyItem(is("FAILED"))))
                .andExpect(jsonPath("$.tables[*].reason", everyItem(containsString("stated reset failure"))));
        long resets = Stream.of(sampleService, secondService)
                .flatMap(service -> mockingDetails(service).getInvocations().stream())
                .filter(call -> call.getMethod().getName().equals("resetDelta"))
                .count();
        assertEquals(2, resets, "resetAll attempts the reset of every table after a failure");
    }

    @Test
    @DisplayName("resetAll with one failing table resets the other and lists one reset and one failed with its reason")
    void resetAllWithOneFailingTable() throws Exception {
        doThrow(new BolRuntimeException("stated reset failure", (Throwable) null)).when(sampleService).resetDelta();

        MvcResult accepted = mvc.perform(authorized(post("/api/odp/views/resetAll")))
                .andExpect(status().isAccepted())
                .andReturn();

        String id = awaitOperation(accepted);
        mvc.perform(authorized(get("/api/odp/operations/" + id)))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.state").value("FAILED"))
                .andExpect(jsonPath("$.cause", containsString(SAMPLE)))
                .andExpect(jsonPath("$.tables.length()").value(2))
                .andExpect(jsonPath("$.tables[?(@.table == '" + SAMPLE + "')].state").value("FAILED"))
                .andExpect(jsonPath("$.tables[?(@.table == '" + SAMPLE + "')].reason",
                        contains(containsString("stated reset failure"))))
                .andExpect(jsonPath("$.tables[?(@.table == '" + SECOND + "')].state").value("DONE"))
                .andExpect(jsonPath("$.tables[?(@.table == '" + SECOND + "')].reason").doesNotExist());
        verify(sampleService, times(1)).resetDelta();
        verify(secondService, times(1)).resetDelta();
    }

    @Test
    @DisplayName("POST /resetAll resets the free tables and its status ends FAILED naming the busy one")
    void resetAllWithABusyTable() throws Exception {
        doThrow(new TableLockedException(SAMPLE)).when(sampleService).resetDelta();

        MvcResult accepted = mvc.perform(authorized(post("/api/odp/views/resetAll")))
                .andExpect(status().isAccepted())
                .andReturn();

        String id = awaitOperation(accepted);
        mvc.perform(authorized(get("/api/odp/operations/" + id)))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.state").value("FAILED"))
                .andExpect(jsonPath("$.cause", containsString(SAMPLE)));
        verify(sampleService, times(1)).resetDelta();
        verify(secondService, times(1)).resetDelta();
    }

    @Test
    @DisplayName("GET /api/odp/operations/{id} answers 404 for an unknown operation")
    void unknownOperation() throws Exception {
        mvc.perform(authorized(get("/api/odp/operations/no-such-id")))
                .andExpect(status().isNotFound());
    }

    /** Waits for the end of the operation the 202 answer accepted and answers its id. */
    private String awaitOperation(MvcResult accepted) throws Exception {
        String id = JsonPath.read(accepted.getResponse().getContentAsString(), "$.id");
        operationExecutor.completion(id).get(5, TimeUnit.SECONDS);
        return id;
    }

    @Test
    @DisplayName("POST /api/odp/views with SAP failing for one table lists every table and that one failed"
            + " with SAP's message")
    void createAllViewsReportsTheFailedView() throws Exception {
        List<String> listed = CATALOGUED_TABLES;
        when(odpConnector.createView(anyString())).thenReturn(new ViewCreationDescription());
        when(odpConnector.createView(SAMPLE))
                .thenThrow(new BolRuntimeException("stated view failure", (Throwable) null));

        MvcResult accepted = mvc.perform(authorized(post("/api/odp/views")))
                .andExpect(status().isAccepted())
                .andExpect(jsonPath("$.operation").value("create-all-views"))
                .andReturn();
        String id = JsonPath.read(accepted.getResponse().getContentAsString(), "$.id");
        assertEquals("http://localhost/api/odp/operations/" + id,
                accepted.getResponse().getHeader(HttpHeaders.LOCATION), "Location of the accepted view creation");

        awaitOperation(accepted);
        mvc.perform(authorized(get("/api/odp/operations/" + id)))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.state").value("FAILED"))
                .andExpect(jsonPath("$.cause", containsString(SAMPLE)))
                .andExpect(jsonPath("$.cause", containsString("stated view failure")))
                .andExpect(jsonPath("$.tables.length()").value(listed.size()))
                .andExpect(jsonPath("$.tables[?(@.table == '" + SAMPLE + "')].state", contains("FAILED")))
                .andExpect(jsonPath("$.tables[?(@.table == '" + SAMPLE + "')].reason",
                        contains(containsString("stated view failure"))))
                .andExpect(jsonPath("$.tables[?(@.table != '" + SAMPLE + "')].state", hasSize(listed.size() - 1)))
                .andExpect(jsonPath("$.tables[?(@.table != '" + SAMPLE + "')].state", everyItem(is("DONE"))));
    }

    @Test
    @DisplayName("L5-01 POST /api/odp/views/{tableName}/importCsv returns 200 and an empty body")
    void importCsv() throws Exception {
        String csv = """
                SALESORGANIZATION;SALESORGANIZATIONCURRENCY;COMPANYCODE;INTERCOMPANYBILLINGCUSTOMER
                S1;EUR;C100;B1
                S2;USD;C200;B2
                """;
        MockMultipartFile file = new MockMultipartFile("file", SAMPLE + ".csv", "text/csv",
                csv.getBytes(StandardCharsets.UTF_8));

        mvc.perform(authorized(multipart("/api/odp/views/" + SAMPLE + "/importCsv").file(file)))
                .andExpect(status().isOk())
                .andExpect(content().string(""));

        ArgumentCaptor<List<Object>> rows = ArgumentCaptor.captor();
        verify(sampleProducer, times(1)).sendBatch(rows.capture(), anyList(), isNull());
        assertEquals(2, rows.getValue().size(), SAMPLE + " rows handed to the producer");
        rows.getValue().forEach(row -> assertInstanceOf(SalesOrganizationDex.class, row, SAMPLE + " row type"));
        verify(secondProducer, never()).sendBatch(anyList(), anyList(), any());
    }
}
