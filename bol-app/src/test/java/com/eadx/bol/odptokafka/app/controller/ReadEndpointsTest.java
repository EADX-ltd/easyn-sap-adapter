package com.eadx.bol.odptokafka.app.controller;

import com.eadx.bol.odptokafka.adapter.dto.odp.sap.TableDescription;
import com.eadx.bol.odptokafka.adapter.dto.odp.sap.ViewCreationDescription;
import com.eadx.bol.odptokafka.adapter.dto.odp.sap.ViewCreationStatus;
import com.eadx.bol.odptokafka.adapter.dto.odp.sap.ViewDescription;
import com.eadx.bol.odptokafka.adapter.odp.OdpDataProvider;
import com.eadx.bol.odptokafka.adapter.odp.RecordCountFilter;
import com.eadx.bol.odptokafka.adapter.odp.impl.OdpConnectorImpl;
import com.eadx.bol.odptokafka.adapter.odp.impl.OdpUtils;
import com.eadx.bol.odptokafka.adapter.odp.TableType;
import com.eadx.bol.odptokafka.adapter.odp.TableViewFailure;
import com.eadx.bol.odptokafka.adapter.odp.ViewListing;
import com.eadx.bol.odptokafka.adapter.service.base.RecordCountChain;
import com.eadx.bol.odptokafka.adapter.table.TestTableCatalogs;
import com.eadx.bol.odptokafka.common.exception.BolRuntimeConditionException;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.jayway.jsonpath.JsonPath;
import com.sap.conn.jco.JCoDestination;
import com.sap.conn.jco.JCoException;
import com.sap.conn.jco.JCoFunction;
import com.sap.conn.jco.JCoParameterList;
import com.sap.conn.jco.JCoRepository;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.HttpHeaders;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.MvcResult;

import java.io.ByteArrayInputStream;
import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.zip.ZipEntry;
import java.util.zip.ZipInputStream;

import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.everyItem;
import static org.hamcrest.Matchers.is;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.asyncDispatch;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.content;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.header;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.request;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

/**
 * L5-01, part 1: the read and view-creation endpoints of {@code SapViewController},
 * {@code SapMetadataController}, {@code RecordController} and {@code OperationController}, with the SAP boundary
 * ({@code OdpConnector}, {@code OdpViewXsd}) and the table services as doubles.
 */
class ReadEndpointsTest extends RestSliceTest {

    @Autowired
    OperationExecutor operationExecutor;

    /** The SAP view name of the sample table, the part after {@code __} in its XSD archive entry name. */
    private static final String SAMPLE_SAP_VIEW = "C_SALESORGANIZATIONDEX";
    private static final String SAMPLE_XSD_ENTRY = "C_SALESORGANIZATIONDEX__C_SALESORGANIZATIONDEX.xsd";
    private static final String XSD_TEXT = "<xs:schema>stated by the test</xs:schema>";

    private static final ObjectMapper JSON = new ObjectMapper();

    private static ViewCreationDescription created() {
        return new ViewCreationDescription().setView(SAMPLE_VIEW).setTableName(SAMPLE)
                .setDescription("created view").setViewCreationStatus(ViewCreationStatus.CREATED);
    }

    private static final String CREATED_JSON =
            "{\"view\":\"C_SALESORGANIZATIONDEX\",\"tableName\":\"C_SALESORGANIZATIONDEX\",\"description\":\"created view\",\"viewCreationStatus\":\"CREATED\"}";

    @Test
    @DisplayName("L5-01 GET /api/odp/views returns 200 and the connector's views")
    void views() throws Exception {
        when(odpConnector.listViews()).thenReturn(new ViewListing(List.of(
                new ViewDescription().setView(SAMPLE_VIEW).setAbapView("CSALESORGDEX").setTableName(SAMPLE).setDescription("first"),
                new ViewDescription().setView("ZROUTE_SECOND").setAbapView("ZROUTESECOND").setTableName(SECOND).setDescription("second")),
                List.of(), 2));

        mvc.perform(authorized(get("/api/odp/views")))
                .andExpect(status().isOk())
                .andExpect(content().contentTypeCompatibleWith(MediaType.APPLICATION_JSON))
                .andExpect(content().json("{\"views\":["
                        + "{\"view\":\"C_SALESORGANIZATIONDEX\",\"abapView\":\"CSALESORGDEX\",\"tableName\":\"C_SALESORGANIZATIONDEX\",\"description\":\"first\"},"
                        + "{\"view\":\"ZROUTE_SECOND\",\"abapView\":\"ZROUTESECOND\",\"tableName\":\"ZROUTE_SECOND\",\"description\":\"second\"}],"
                        + "\"failures\":[]}", true));
    }

    @Test
    @DisplayName("L5-01 GET /api/odp/tables/C_SALESORGANIZATIONDEX/view returns 200 and the table's view")
    void tablesView() throws Exception {
        when(odpConnector.getViewNameAndDescription(SAMPLE)).thenReturn(List.of(
                new ViewDescription().setView(SAMPLE_VIEW).setAbapView("CSALESORGDEX").setTableName(SAMPLE).setDescription("the view")));

        mvc.perform(authorized(get("/api/odp/tables/C_SALESORGANIZATIONDEX/view")))
                .andExpect(status().isOk())
                .andExpect(content().json(
                        "[{\"view\":\"C_SALESORGANIZATIONDEX\",\"abapView\":\"CSALESORGDEX\",\"tableName\":\"C_SALESORGANIZATIONDEX\",\"description\":\"the view\"}]", true));
    }

    @Test
    @DisplayName("L5-01 GET /api/odp/tables returns 200 and the listed table names")
    void tables() throws Exception {
        MvcResult result = mvc.perform(authorized(get("/api/odp/tables")))
                .andExpect(status().isOk())
                .andExpect(content().contentTypeCompatibleWith(MediaType.APPLICATION_JSON))
                .andReturn();

        List<String> body = JSON.readValue(result.getResponse().getContentAsString(), new TypeReference<>() {
        });
        assertEquals(new HashSet<>(CATALOGUED_TABLES), new HashSet<>(body), "table names of the endpoint");
        assertEquals(body.size(), new HashSet<>(body).size(), "no table name twice");
    }

    @Test
    @DisplayName("L5-01 GET /api/odp/tables/MAT returns 200 and the connector's matching tables")
    void tableSearch() throws Exception {
        when(odpConnector.getTables("MAT")).thenReturn(List.of(
                new TableDescription().setName("MATA").setDescription("one"),
                new TableDescription().setName("MATB").setDescription("two")));

        mvc.perform(authorized(get("/api/odp/tables/MAT")))
                .andExpect(status().isOk())
                .andExpect(content().json(
                        "[{\"name\":\"MATA\",\"description\":\"one\"},{\"name\":\"MATB\",\"description\":\"two\"}]", true));
    }

    @Test
    @DisplayName("L5-01 GET /api/odp/tables/C_SALESORGANIZATIONDEX/xsd returns 200 and the view's XSD as octet-stream")
    void tableXsd() throws Exception {
        byte[] xsd = XSD_TEXT.getBytes(StandardCharsets.UTF_8);
        when(odpViewXsd.fetchXsd(SAMPLE_SAP_VIEW)).thenReturn(new ByteArrayInputStream(xsd));

        mvc.perform(authorized(get("/api/odp/tables/C_SALESORGANIZATIONDEX/xsd")))
                .andExpect(status().isOk())
                .andExpect(content().contentType(MediaType.APPLICATION_OCTET_STREAM))
                .andExpect(content().bytes(xsd));

        verify(odpViewXsd).fetchXsd(SAMPLE_SAP_VIEW);
    }

    @Test
    @DisplayName("L5-01 GET /api/odp/views/ZROUTE_SECOND$E/xsd returns 200 and the view's XSD as octet-stream")
    void viewXsd() throws Exception {
        byte[] xsd = XSD_TEXT.getBytes(StandardCharsets.UTF_8);
        when(odpViewXsd.fetchXsd("ZROUTE_SECOND$E")).thenReturn(new ByteArrayInputStream(xsd));

        mvc.perform(authorized(get("/api/odp/views/{viewName}/xsd", "ZROUTE_SECOND$E")))
                .andExpect(status().isOk())
                .andExpect(content().contentType(MediaType.APPLICATION_OCTET_STREAM))
                .andExpect(content().bytes(xsd));
    }

    @Test
    @DisplayName("L5-01 GET /api/odp/views/xsd returns 200 and a zip with one XSD per table")
    void xsdArchive() throws Exception {
        when(odpViewXsd.fetchXsd(anyString()))
                .thenAnswer(invocation -> new ByteArrayInputStream(new byte[0]));
        when(odpViewXsd.fetchXsd(SAMPLE_SAP_VIEW))
                .thenAnswer(invocation -> new ByteArrayInputStream(XSD_TEXT.getBytes(StandardCharsets.UTF_8)));

        MvcResult started = mvc.perform(authorized(get("/api/odp/views/xsd")))
                .andExpect(request().asyncStarted())
                .andReturn();
        MvcResult result = mvc.perform(asyncDispatch(started))
                .andExpect(status().isOk())
                .andExpect(content().contentType("application/zip"))
                .andExpect(header().string(HttpHeaders.CONTENT_DISPOSITION, "attachment; filename=xsd.zip"))
                .andReturn();

        Map<String, String> entries = new HashMap<>();
        try (ZipInputStream zip = new ZipInputStream(new ByteArrayInputStream(result.getResponse().getContentAsByteArray()))) {
            for (ZipEntry entry = zip.getNextEntry(); entry != null; entry = zip.getNextEntry()) {
                entries.put(entry.getName(), new String(zip.readAllBytes(), StandardCharsets.UTF_8));
            }
        }
        assertEquals(CATALOGUED_TABLES.size(), entries.size(), "one archive entry per listed table");
        assertEquals(XSD_TEXT, entries.get(SAMPLE_XSD_ENTRY), "archive entry " + SAMPLE_XSD_ENTRY);
    }

    @Test
    @DisplayName("L5-01 GET /api/odp/views/C_SALESORGANIZATIONDEX/recordCount returns 200 and the service's record count")
    void recordCount() throws Exception {
        when(sampleService.getSapRecordCount(null, null, null)).thenReturn(42L);

        mvc.perform(authorized(get("/api/odp/views/C_SALESORGANIZATIONDEX/recordCount")))
                .andExpect(status().isOk())
                .andExpect(content().json("{\"recordCount\":42}", true));

        verify(sampleService).getSapRecordCount(null, null, null);
    }

    @ParameterizedTest
    @ValueSource(strings = {"1 = 1 OR 1 = 1", "SALESORGANIZATION IN ( SELECT SALESORGANIZATION FROM C_SALESORGANIZATIONDEX )"})
    @DisplayName("GET /api/odp/views/C_SALESORGANIZATIONDEX/recordCount with a free-form filter returns 400 and calls no service")
    void recordCountRejectsFreeFormFilter(String filter) throws Exception {
        mvc.perform(authorized(get("/api/odp/views/C_SALESORGANIZATIONDEX/recordCount").param("filter", filter)))
                .andExpect(status().isBadRequest());

        verify(sampleService, never()).getSapRecordCount(any(), any(), any());
        verify(sampleService, never()).getSapRecordCount();
    }

    @Test
    @DisplayName("GET /api/odp/views/C_SALESORGANIZATIONDEX/recordCount with field, operator and value returns 200 and the service's count")
    void recordCountWithStructuredFilter() throws Exception {
        when(sampleService.getSapRecordCount("SALESORGANIZATION", "EQ", "0001")).thenReturn(42L);

        mvc.perform(authorized(get("/api/odp/views/C_SALESORGANIZATIONDEX/recordCount")
                        .param("field", "SALESORGANIZATION")
                        .param("operator", "EQ")
                        .param("value", "0001")))
                .andExpect(status().isOk())
                .andExpect(content().json("{\"recordCount\":42}", true));

        verify(sampleService).getSapRecordCount("SALESORGANIZATION", "EQ", "0001");
    }

    @Test
    @DisplayName("record-count body is exactly {\"recordCount\":<n>}")
    void recordCountBodyIsExact() throws Exception {
        when(sampleService.getSapRecordCount(null, null, null)).thenReturn(42L);

        mvc.perform(authorized(get("/api/odp/tables/C_SALESORGANIZATIONDEX/record-count")))
                .andExpect(status().isOk())
                .andExpect(content().string("{\"recordCount\":42}"));
    }

    @Test
    @DisplayName("error body is a ProblemDetail whose detail and message carry the text")
    void errorBodyIsExact() throws Exception {
        String text = "Free-form record-count filters are not accepted; use the parameters field, operator and value";
        String path = "/api/odp/tables/C_SALESORGANIZATIONDEX/record-count";
        mvc.perform(authorized(get(path).param("filter", "1 = 1 OR 1 = 1")))
                .andExpect(status().isBadRequest())
                .andExpect(content().contentTypeCompatibleWith(MediaType.APPLICATION_PROBLEM_JSON))
                .andExpect(jsonPath("$.status").value(400))
                .andExpect(jsonPath("$.detail").value(text))
                .andExpect(jsonPath("$.message").value(text))
                .andExpect(jsonPath("$.instance").value(path));
    }

    @Test
    @DisplayName("GET /api/odp/views answers 502 when the SAP call fails")
    void viewsAnswer502WhenSapCallFails() throws Exception {
        when(odpConnector.listViews()).thenReturn(new ViewListing(List.of(), List.of(new TableViewFailure(SECOND,
                OdpUtils.sapError(new JCoException(JCoException.JCO_ERROR_COMMUNICATION, "JCO_ERROR_COMMUNICATION",
                        "communication failure in this test")))), 0));

        mvc.perform(authorized(get("/api/odp/views")))
                .andExpect(status().isBadGateway())
                .andExpect(jsonPath("$.message", containsString("communication failure in this test")));
    }

    @Test
    @DisplayName("GET /api/odp/tables/{tableName}/record-count answers 502 when SAP answers the count with an error")
    void tablesRecordCountAnswers502WhenSapAnswersWithError() throws Exception {
        OdpConnectorImpl connector = connectorWhoseCountFails();
        when(sampleService.getSapRecordCount(null, null, null))
                .thenAnswer(inv -> RecordCountChain.countAll(connector, "C_SALESORGANIZATIONDEX"));

        mvc.perform(authorized(get("/api/odp/tables/C_SALESORGANIZATIONDEX/record-count")))
                .andExpect(status().isBadGateway())
                .andExpect(jsonPath("$.message", containsString("system failure stated by the test")));
    }

    @Test
    @DisplayName("GET /api/odp/views/{tableName}/recordCount answers 502 when SAP answers the count with an error")
    void viewsRecordCountAnswers502WhenSapAnswersWithError() throws Exception {
        OdpConnectorImpl connector = connectorWhoseCountFails();
        when(sampleService.getSapRecordCount(null, null, null))
                .thenAnswer(inv -> RecordCountChain.countAll(connector, "C_SALESORGANIZATIONDEX"));

        mvc.perform(authorized(get("/api/odp/views/C_SALESORGANIZATIONDEX/recordCount")))
                .andExpect(status().isBadGateway())
                .andExpect(jsonPath("$.message", containsString("system failure stated by the test")));
    }

    @Test
    @DisplayName("GET /api/odp/tables/{tableName}/record-count answers 503 while the SAP connection is down")
    void tablesRecordCountAnswers503WhileSapConnectionIsDown() throws Exception {
        OdpDataProvider provider = mock(OdpDataProvider.class);
        when(provider.getDestination())
                .thenThrow(BolRuntimeConditionException.withMessage("SAP connection is not open in this test"));
        when(provider.getJCoRepository())
                .thenThrow(BolRuntimeConditionException.withMessage("SAP connection is not open in this test"));
        OdpConnectorImpl connector = new OdpConnectorImpl(provider, TestTableCatalogs.lazily(TestTableCatalogs.ofDefinitions(List.of())));
        when(sampleService.getSapRecordCount(null, null, null))
                .thenAnswer(inv -> RecordCountChain.countAll(connector, "C_SALESORGANIZATIONDEX"));

        mvc.perform(authorized(get("/api/odp/tables/C_SALESORGANIZATIONDEX/record-count")))
                .andExpect(status().isServiceUnavailable());
    }

    /** A real connector over JCo doubles whose {@code ZGET_TABLE_RECORDS} call SAP answers with a system failure. */
    private static OdpConnectorImpl connectorWhoseCountFails() throws JCoException {
        JCoDestination destination = mock(JCoDestination.class);
        JCoRepository repository = mock(JCoRepository.class);
        JCoFunction function = mock(JCoFunction.class);
        when(repository.getFunction("ZGET_TABLE_RECORDS")).thenReturn(function);
        when(function.getImportParameterList()).thenReturn(mock(JCoParameterList.class));
        doThrow(new JCoException(JCoException.JCO_ERROR_SYSTEM_FAILURE, "RFC_ERROR_SYSTEM_FAILURE",
                "system failure stated by the test")).when(function).execute(destination);
        OdpDataProvider provider = mock(OdpDataProvider.class);
        when(provider.getDestination()).thenReturn(destination);
        when(provider.getJCoRepository()).thenReturn(repository);
        return new OdpConnectorImpl(provider, TestTableCatalogs.lazily(TestTableCatalogs.ofDefinitions(List.of())));
    }

    @Test
    @DisplayName("a filter the service rejects returns 400")
    void recordCountRejectedByServiceReturns400() throws Exception {
        when(sampleService.getSapRecordCount("NOPE", "EQ", "1"))
                .thenAnswer(inv -> RecordCountFilter.of("C_SALESORGANIZATIONDEX", Set.of("SALESORGANIZATION"), "NOPE", "EQ", "1"));

        mvc.perform(authorized(get("/api/odp/views/C_SALESORGANIZATIONDEX/recordCount")
                        .param("field", "NOPE")
                        .param("operator", "EQ")
                        .param("value", "1")))
                .andExpect(status().isBadRequest());
    }

    @Test
    @DisplayName("L5-01 POST /api/odp/views/C_SALESORGANIZATIONDEX returns 200 and the created view")
    void createView() throws Exception {
        when(odpConnector.createView(SAMPLE)).thenReturn(created());

        mvc.perform(authorized(post("/api/odp/views/C_SALESORGANIZATIONDEX")))
                .andExpect(status().isOk())
                .andExpect(content().json(CREATED_JSON, true));
    }

    @Test
    @DisplayName("L5-01 POST /api/odp/views/C_SALESORGANIZATIONDEX/true returns 200 and the created master-data view")
    void createViewWithMasterFlag() throws Exception {
        when(odpConnector.createView(SAMPLE, TableType.MASTER_DATA)).thenReturn(created());

        mvc.perform(authorized(post("/api/odp/views/C_SALESORGANIZATIONDEX/true")))
                .andExpect(status().isOk())
                .andExpect(content().json(CREATED_JSON, true));
    }

    @Test
    @DisplayName("L5-01 POST /api/odp/views/createAlt returns 200 and the created view")
    void createViewAlt() throws Exception {
        when(odpConnector.createView(SAMPLE, TableType.TRANSACTIONAL)).thenReturn(created());

        mvc.perform(authorized(post("/api/odp/views/createAlt").param("tableName", SAMPLE).param("isMaster", "false")))
                .andExpect(status().isOk())
                .andExpect(content().json(CREATED_JSON, true));
    }

    @Test
    @DisplayName("L5-01 POST /api/odp/views returns 202 and its status counts the views created")
    void createAllViews() throws Exception {
        when(odpConnector.createView(SAMPLE)).thenReturn(created());

        MvcResult accepted = mvc.perform(authorized(post("/api/odp/views")))
                .andExpect(status().isAccepted())
                .andExpect(jsonPath("$.operation").value("create-all-views"))
                .andReturn();
        String id = JsonPath.read(accepted.getResponse().getContentAsString(), "$.id");
        operationExecutor.completion(id).get(5, TimeUnit.SECONDS);

        Set<String> listed = new HashSet<>(CATALOGUED_TABLES);
        String status = mvc.perform(authorized(get("/api/odp/operations/" + id)))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.state").value("DONE"))
                .andExpect(jsonPath("$.outcome").value(listed.size() + " of " + listed.size() + " views created"))
                .andExpect(jsonPath("$.tables[*].state", everyItem(is("DONE"))))
                .andReturn().getResponse().getContentAsString();
        List<String> reported = JsonPath.read(status, "$.tables[*].table");
        assertEquals(listed.size(), reported.size(), "one tables entry per listed table");
        assertEquals(listed, new HashSet<>(reported), "table names of the tables entries");
        for (String table : listed) {
            verify(odpConnector).createView(table);
        }
    }
}
