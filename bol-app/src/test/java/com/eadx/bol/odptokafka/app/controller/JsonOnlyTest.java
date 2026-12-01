package com.eadx.bol.odptokafka.app.controller;

import com.eadx.bol.odptokafka.adapter.dto.odp.sap.ViewCreationDescription;
import com.eadx.bol.odptokafka.adapter.dto.odp.sap.ViewCreationStatus;
import com.eadx.bol.odptokafka.adapter.odp.TableType;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.springframework.http.MediaType;
import org.springframework.mock.web.MockHttpServletResponse;
import org.springframework.test.web.servlet.request.MockHttpServletRequestBuilder;

import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.put;

/**
 * Every public ODP handler that writes a JSON body and declared no media type answers JSON only: a request that
 * accepts only {@code application/xml} gets no XML body. Routes the application does not map are not tested
 * here.
 */
class JsonOnlyTest extends RestSliceTest {

    @BeforeEach
    void answersWithBodies() {
        ViewCreationDescription created = new ViewCreationDescription().setView(SAMPLE_VIEW).setTableName(SAMPLE)
                .setDescription("created view").setViewCreationStatus(ViewCreationStatus.CREATED);
        when(odpConnector.createView(anyString())).thenReturn(created);
        when(odpConnector.createView(anyString(), any(TableType.class))).thenReturn(created);
        when(sampleService.getSapRecordCount(any(), any(), any())).thenReturn(42L);
    }

    static Stream<Arguments> handlersAnsweringWithBodies() {
        return Stream.of(
                row("POST /api/odp/tables/{tableName}/full-loads", post("/api/odp/tables/" + SAMPLE + "/full-loads")),
                row("PUT /api/odp/views/{tableName}/fullLoad", put("/api/odp/views/" + SAMPLE + "/fullLoad")),
                row("POST /api/odp/tables/{tableName}/view", post("/api/odp/tables/" + SAMPLE + "/view")),
                row("POST /api/odp/views/{tableName}", post("/api/odp/views/" + SAMPLE)),
                row("POST /api/odp/views/{tableName}/{isMaster}", post("/api/odp/views/" + SAMPLE + "/true")),
                row("POST /api/odp/views/createAlt", post("/api/odp/views/createAlt")
                        .param("tableName", SAMPLE).param("isMaster", "true")),
                row("GET /api/odp/views/{tableName}/recordCount", get("/api/odp/views/" + SAMPLE + "/recordCount")),
                row("GET /api/odp/tables/{tableName}/record-count", get("/api/odp/tables/" + SAMPLE + "/record-count")),
                row("POST /api/odp/tables/resets", post("/api/odp/tables/resets")),
                row("POST /api/odp/views/resetAll", post("/api/odp/views/resetAll")),
                row("POST /api/odp/views", post("/api/odp/views")));
    }

    private static Arguments row(String label, MockHttpServletRequestBuilder request) {
        return Arguments.of(label, request);
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("handlersAnsweringWithBodies")
    void anXmlOnlyRequestGetsNoXmlBody(String label, MockHttpServletRequestBuilder request) throws Exception {
        MockHttpServletResponse response = mvc.perform(authorized(request).accept(MediaType.APPLICATION_XML))
                .andReturn().getResponse();

        String contentType = response.getContentType();
        if (contentType != null) {
            MediaType type = MediaType.parseMediaType(contentType);
            assertFalse(type.isCompatibleWith(MediaType.APPLICATION_XML) || type.isCompatibleWith(MediaType.TEXT_XML),
                    label + ": Content-Type is " + contentType);
        }
        String body = response.getContentAsString().trim();
        assertFalse(body.startsWith("<"), label + ": the body starts with '<'");
    }
}
