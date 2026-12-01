package com.eadx.bol.odptokafka.app.controller;

import com.eadx.bol.odptokafka.adapter.dto.odp.sap.TableDescription;
import com.eadx.bol.odptokafka.adapter.dto.odp.sap.ViewCreationDescription;
import com.eadx.bol.odptokafka.adapter.dto.odp.sap.ViewCreationStatus;
import com.eadx.bol.odptokafka.adapter.service.base.OdpService;
import com.eadx.bol.odptokafka.adapter.odp.TableType;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.HttpMethod;
import org.springframework.mock.web.MockHttpServletResponse;
import org.springframework.mock.web.MockMultipartFile;
import org.springframework.test.web.servlet.MvcResult;
import org.springframework.test.web.servlet.request.MockHttpServletRequestBuilder;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.asyncDispatch;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.multipart;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.request;

/**
 * AC2: every deprecated route answers as its resource-style successor does and carries the
 * {@code Deprecation} header of RFC 9745; the successor carries none. Expected answers are the old
 * route's own answers in the same run, over the doubles stated here.
 */
class RouteAliasTest extends RestSliceTest {

    /** The deprecation date of the old routes, 2026-11-23T00:00Z, in the RFC 9745 form {@code @<epoch seconds>}. */
    private static final String DEPRECATION = "@" + Instant.parse("2026-11-23T00:00:00Z").getEpochSecond();
    /** The URI variable that names a finished full load, for the status routes. */
    private static final String FULL_LOAD_ID = "{fullLoadId}";
    private static final String CSV = "SALESORGANIZATION;SALESORGANIZATIONCURRENCY;COMPANYCODE;INTERCOMPANYBILLINGCUSTOMER\nS100;EUR;C100;B100\n";
    private static final ObjectMapper JSON = new ObjectMapper();

    @Autowired
    FullLoadExecutor fullLoadExecutor;

    @Autowired
    OperationExecutor operationExecutor;

    static Stream<Arguments> routePairs() {
        return Stream.of(
                Arguments.of("PUT /api/odp/views/C_SALESORGANIZATIONDEX/fullLoad", "POST /api/odp/tables/C_SALESORGANIZATIONDEX/full-loads"),
                Arguments.of("GET /api/odp/fullLoads/" + FULL_LOAD_ID, "GET /api/odp/full-loads/" + FULL_LOAD_ID),
                Arguments.of("GET /api/odp/tables/MAT", "GET /api/odp/tables?search=MAT"),
                Arguments.of("POST /api/odp/views/C_SALESORGANIZATIONDEX", "POST /api/odp/tables/C_SALESORGANIZATIONDEX/view"),
                Arguments.of("POST /api/odp/views/C_SALESORGANIZATIONDEX/true", "POST /api/odp/tables/C_SALESORGANIZATIONDEX/view?master=true"),
                Arguments.of("POST /api/odp/views/createAlt?tableName=C_SALESORGANIZATIONDEX&isMaster=false",
                        "POST /api/odp/tables/C_SALESORGANIZATIONDEX/view?master=false"),
                Arguments.of("GET /api/odp/views/C_SALESORGANIZATIONDEX/recordCount", "GET /api/odp/tables/C_SALESORGANIZATIONDEX/record-count"),
                Arguments.of("POST /api/odp/views/C_SALESORGANIZATIONDEX/reset", "POST /api/odp/tables/C_SALESORGANIZATIONDEX/resets"),
                Arguments.of("POST /api/odp/views/resetAll", "POST /api/odp/tables/resets"),
                Arguments.of("POST multipart /api/odp/views/C_SALESORGANIZATIONDEX/importCsv", "POST multipart /api/odp/tables/C_SALESORGANIZATIONDEX/records"));
    }

    @BeforeEach
    void answersOfTheDoubles() {
        when(sampleService.loadBatches(eq(OdpService.ExtractionMode.F), any())).thenReturn(7L);
        when(odpConnector.getTables("MAT")).thenReturn(List.of(
                new TableDescription().setName("MATA").setDescription("one"),
                new TableDescription().setName("MATB").setDescription("two")));
        when(odpConnector.createView(SAMPLE)).thenReturn(view("default view"));
        when(odpConnector.createView(SAMPLE, TableType.MASTER_DATA)).thenReturn(view("master view"));
        when(odpConnector.createView(SAMPLE, TableType.TRANSACTIONAL)).thenReturn(view("transactional view"));
        when(sampleService.getSapRecordCount(null, null, null)).thenReturn(42L);
    }

    private static ViewCreationDescription view(String description) {
        return new ViewCreationDescription().setView("C_SALESORGANIZATIONDEX").setTableName(SAMPLE)
                .setDescription(description).setViewCreationStatus(ViewCreationStatus.CREATED);
    }

    @ParameterizedTest(name = "AC2 {0} and {1} answer alike")
    @MethodSource("routePairs")
    void oldAndNewRouteAnswerAlike(String oldRoute, String newRoute) throws Exception {
        String fullLoadId = oldRoute.contains(FULL_LOAD_ID) ? finishedFullLoad() : "";

        MockHttpServletResponse oldAnswer = call(oldRoute, fullLoadId);
        MockHttpServletResponse newAnswer = call(newRoute, fullLoadId);

        assertTrue(oldAnswer.getStatus() < 300, oldRoute + " should succeed on the stubs but answered "
                + oldAnswer.getStatus() + " " + oldAnswer.getContentAsString());
        assertEquals(oldAnswer.getStatus(), newAnswer.getStatus(), "status of " + newRoute);
        assertEquals(body(oldAnswer), body(newAnswer), "body of " + newRoute);
        assertEquals(DEPRECATION, oldAnswer.getHeader("Deprecation"), "Deprecation of " + oldRoute);
        assertNull(newAnswer.getHeader("Deprecation"), "Deprecation of " + newRoute);
    }

    /** Runs a full load of the sample table to its end and answers its id. */
    private String finishedFullLoad() throws Exception {
        String id = fullLoadExecutor.submit(SAMPLE, () -> 7L).id();
        fullLoadExecutor.completion(id).get(10, TimeUnit.SECONDS);
        return id;
    }

    /**
     * Calls a route written {@code <METHOD> [multipart] <uri>}; a streamed answer is dispatched to its end,
     * and an accepted run is awaited, so the next call of the same operation is not refused as busy.
     */
    private MockHttpServletResponse call(String route, String fullLoadId) throws Exception {
        String[] parts = route.split(" ");
        String uri = parts[parts.length - 1];
        MockHttpServletRequestBuilder builder = parts.length == 3
                ? multipart(uri).file(new MockMultipartFile("file", "C_SALESORGANIZATIONDEX.csv", "text/csv",
                        CSV.getBytes(StandardCharsets.UTF_8)))
                : request(HttpMethod.valueOf(parts[0]), uri, fullLoadId);
        MvcResult result = mvc.perform(authorized(builder)).andReturn();
        if (result.getRequest().isAsyncStarted()) {
            result = mvc.perform(asyncDispatch(result)).andReturn();
        }
        MockHttpServletResponse response = result.getResponse();
        if (response.getStatus() == 202) {
            String id = JSON.readTree(response.getContentAsString()).get("id").asText();
            CompletableFuture<Void> completion = operationExecutor.status(id)
                    .map(status -> operationExecutor.completion(id))
                    .orElseGet(() -> fullLoadExecutor.completion(id));
            completion.get(10, TimeUnit.SECONDS);
        }
        return response;
    }

    /** The answer's body: JSON as a tree, the {@code id} of an accepted run masked; any other body as text. */
    private static Object body(MockHttpServletResponse response) throws Exception {
        String content = response.getContentAsString(StandardCharsets.UTF_8);
        String type = response.getContentType();
        if (type == null || !type.contains("json") || content.isEmpty()) {
            return content;
        }
        JsonNode tree = JSON.readTree(content);
        if (response.getStatus() == 202 && tree instanceof ObjectNode run) {
            run.put("id", "<masked>");
        }
        return tree;
    }
}
