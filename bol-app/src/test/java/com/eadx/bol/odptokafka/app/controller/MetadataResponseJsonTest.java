package com.eadx.bol.odptokafka.app.controller;

import com.eadx.bol.odptokafka.adapter.dto.odp.sap.TableDescription;
import com.eadx.bol.odptokafka.adapter.dto.odp.sap.ViewCreationDescription;
import com.eadx.bol.odptokafka.adapter.dto.odp.sap.ViewCreationStatus;
import com.eadx.bol.odptokafka.adapter.dto.odp.sap.ViewDescription;
import com.eadx.bol.odptokafka.adapter.odp.TableType;
import com.eadx.bol.odptokafka.adapter.odp.ViewListing;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.json.JsonMapper;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.mock.web.MockHttpServletResponse;
import org.springframework.test.web.servlet.request.MockHttpServletRequestBuilder;

import java.util.List;
import java.util.Set;
import java.util.TreeSet;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;

/**
 * Pins the JSON field names of the SAP-metadata responses: each endpoint answers exactly the fields the
 * SAP description types carried on the wire before the endpoints got response types of their own.
 */
class MetadataResponseJsonTest extends RestSliceTest {

    private static final Set<String> VIEW_FIELDS = Set.of("view", "abapView", "tableName", "description");
    private static final Set<String> TABLE_FIELDS = Set.of("name", "description");
    private static final Set<String> VIEW_CREATION_FIELDS =
            Set.of("view", "tableName", "description", "viewCreationStatus");

    private final JsonMapper reader = new JsonMapper();

    @BeforeEach
    void stubConnectorWithEveryFieldSet() {
        ViewDescription view = new ViewDescription().setView("C_SALESORGANIZATIONDEX").setAbapView("CSALESORGDEX")
                .setTableName(SAMPLE).setDescription("sales organizations");
        when(odpConnector.listViews()).thenReturn(new ViewListing(List.of(view), List.of(), 1));
        when(odpConnector.getViewNameAndDescription(SAMPLE)).thenReturn(List.of(view));
        when(odpConnector.getTables(anyString()))
                .thenReturn(List.of(new TableDescription().setName(SAMPLE).setDescription("sales organizations")));
        ViewCreationDescription created = new ViewCreationDescription().setView("C_SALESORGANIZATIONDEX").setTableName(SAMPLE)
                .setDescription("created view").setViewCreationStatus(ViewCreationStatus.CREATED);
        when(odpConnector.createView(anyString())).thenReturn(created);
        when(odpConnector.createView(anyString(), any(TableType.class))).thenReturn(created);
    }

    @Test
    void allViewsAnswerTheViewFields() throws Exception {
        assertFieldNames("GET /api/odp/views", firstElement(get("/api/odp/views"), "views"), VIEW_FIELDS);
    }

    @Test
    void oneTablesViewAnswersTheViewFields() throws Exception {
        assertFieldNames("GET /api/odp/tables/{tableName}/view",
                firstElement(get("/api/odp/tables/C_SALESORGANIZATIONDEX/view")), VIEW_FIELDS);
    }

    @Test
    void tableSearchAnswersTheTableFields() throws Exception {
        assertFieldNames("GET /api/odp/tables?search",
                firstElement(get("/api/odp/tables").param("search", "X")), TABLE_FIELDS);
    }

    @Test
    void createViewAnswersTheViewCreationFields() throws Exception {
        JsonNode body = body(post("/api/odp/tables/C_SALESORGANIZATIONDEX/view"));
        assertFieldNames("POST /api/odp/tables/{tableName}/view", body, VIEW_CREATION_FIELDS);
        assertEquals(ViewCreationStatus.CREATED.name(), body.path("viewCreationStatus").asText(),
                "POST /api/odp/tables/{tableName}/view viewCreationStatus");
    }

    @Test
    void createViewAltAnswersTheViewCreationFields() throws Exception {
        JsonNode body = body(post("/api/odp/views/createAlt").param("tableName", SAMPLE).param("isMaster", "true"));
        assertFieldNames("POST /api/odp/views/createAlt", body, VIEW_CREATION_FIELDS);
        assertEquals(ViewCreationStatus.CREATED.name(), body.path("viewCreationStatus").asText(),
                "POST /api/odp/views/createAlt viewCreationStatus");
    }

    private JsonNode firstElement(MockHttpServletRequestBuilder request) throws Exception {
        return onlyElement(body(request));
    }

    /** The one element of the array the answer object holds under {@code field}. */
    private JsonNode firstElement(MockHttpServletRequestBuilder request, String field) throws Exception {
        return onlyElement(body(request).path(field));
    }

    private static JsonNode onlyElement(JsonNode body) {
        assertTrue(body.isArray() && body.size() == 1, "expected a one-element array, was " + body.getNodeType());
        return body.get(0);
    }

    private JsonNode body(MockHttpServletRequestBuilder request) throws Exception {
        MockHttpServletResponse response = mvc.perform(authorized(request)).andReturn().getResponse();
        assertEquals(200, response.getStatus(), "status");
        return reader.readTree(response.getContentAsString());
    }

    private static void assertFieldNames(String endpoint, JsonNode object, Set<String> expected) {
        assertTrue(object.isObject(), endpoint + ": expected a JSON object, was " + object.getNodeType());
        Set<String> actual = new TreeSet<>();
        object.fieldNames().forEachRemaining(actual::add);
        assertEquals(new TreeSet<>(expected), actual, endpoint + " field names");
    }
}
