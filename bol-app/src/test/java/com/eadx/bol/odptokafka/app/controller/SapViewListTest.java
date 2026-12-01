package com.eadx.bol.odptokafka.app.controller;

import com.eadx.bol.odptokafka.adapter.dto.odp.sap.ViewDescription;
import com.eadx.bol.odptokafka.adapter.odp.SapFunctionMissingException;
import com.eadx.bol.odptokafka.adapter.odp.TableViewFailure;
import com.eadx.bol.odptokafka.adapter.odp.ViewListing;
import com.eadx.bol.odptokafka.common.exception.BolRuntimeConditionException;
import com.eadx.bol.odptokafka.common.exception.BolRuntimeException;
import org.junit.jupiter.api.Test;
import org.springframework.http.MediaType;

import java.util.List;

import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.containsString;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.content;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

/**
 * {@code GET /api/odp/views} answers the views of the tables that answered and one failure per table whose SAP call
 * failed, with the connector ({@code OdpConnector}) as the stubbed SAP boundary; when every table failed it answers
 * the status the exception handler gives the first failure.
 */
class SapViewListTest extends RestSliceTest {

    private static final String VIEWS = "/api/odp/views";
    private static final String SAP_ERROR_TEXT = "SAP error group G key K: sap error in this test";
    private static final String CONDITION_TEXT = "condition failure in this test";
    private static final String MISSING_MODULE_TEXT = "SAP function module ZGET_CDS_VIEW not found (table ZROUTE_SECOND)";

    private static ViewDescription sampleView() {
        return new ViewDescription().setView("C_SALESORGANIZATIONDEX").setAbapView("CSALESORGDEX").setTableName(SAMPLE)
                .setDescription("first");
    }

    private static RuntimeException sapError() {
        return BolRuntimeException.sapError("sap error in this test", "G", "K", null);
    }

    private void stubSecondFailing(RuntimeException error) {
        when(odpConnector.listViews()).thenReturn(new ViewListing(List.of(sampleView()),
                List.of(new TableViewFailure(SECOND, error)), 1));
    }

    private void stubEveryTableFailing(RuntimeException error) {
        when(odpConnector.listViews()).thenReturn(new ViewListing(List.of(),
                List.of(new TableViewFailure(SAMPLE, error), new TableViewFailure(SECOND, error)), 0));
    }

    @Test
    void partialListCarriesViewsAndFailure() throws Exception {
        stubSecondFailing(sapError());

        mvc.perform(authorized(get(VIEWS)))
                .andExpect(status().isOk())
                .andExpect(content().contentTypeCompatibleWith(MediaType.APPLICATION_JSON))
                .andExpect(content().json("{\"views\":["
                        + "{\"view\":\"C_SALESORGANIZATIONDEX\",\"abapView\":\"CSALESORGDEX\",\"tableName\":\"C_SALESORGANIZATIONDEX\",\"description\":\"first\"}],"
                        + "\"failures\":[{\"tableName\":\"ZROUTE_SECOND\",\"kind\":\"SAP_ERROR\","
                        + "\"message\":\"" + SAP_ERROR_TEXT + "\"}]}", true));
    }

    @Test
    void unreachableTableIsKindSapUnreachable() throws Exception {
        stubSecondFailing(BolRuntimeConditionException.withMessage(CONDITION_TEXT));

        mvc.perform(authorized(get(VIEWS)))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.failures[0].tableName").value(SECOND))
                .andExpect(jsonPath("$.failures[0].kind").value("SAP_UNREACHABLE"))
                .andExpect(jsonPath("$.failures[0].message").value(CONDITION_TEXT));
    }

    @Test
    void missingModuleIsKindMissingFunctionModule() throws Exception {
        stubSecondFailing(new SapFunctionMissingException(MISSING_MODULE_TEXT));

        mvc.perform(authorized(get(VIEWS)))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.failures[0].tableName").value(SECOND))
                .andExpect(jsonPath("$.failures[0].kind").value("MISSING_FUNCTION_MODULE"))
                .andExpect(jsonPath("$.failures[0].message").value(MISSING_MODULE_TEXT));
    }

    @Test
    void otherFailureAnswersFixedMessage() throws Exception {
        stubSecondFailing(new IllegalStateException("unexpected failure in this test"));

        mvc.perform(authorized(get(VIEWS)))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.failures[0].tableName").value(SECOND))
                .andExpect(jsonPath("$.failures[0].kind").value("OTHER"))
                .andExpect(jsonPath("$.failures[0].message").value("Unexpected error"))
                .andExpect(content().string(not(containsString("unexpected failure in this test"))));
    }

    @Test
    void everyTableFailingWithSapErrorAnswers502() throws Exception {
        stubEveryTableFailing(sapError());

        mvc.perform(authorized(get(VIEWS)))
                .andExpect(status().isBadGateway())
                .andExpect(content().contentTypeCompatibleWith(MediaType.APPLICATION_PROBLEM_JSON))
                .andExpect(jsonPath("$.status").value(502))
                .andExpect(jsonPath("$.detail").value(SAP_ERROR_TEXT));
    }

    @Test
    void everyTableFailingWhileUnreachableAnswers503() throws Exception {
        stubEveryTableFailing(BolRuntimeConditionException.withMessage(CONDITION_TEXT));

        mvc.perform(authorized(get(VIEWS)))
                .andExpect(status().isServiceUnavailable())
                .andExpect(jsonPath("$.status").value(503))
                .andExpect(jsonPath("$.detail").value(CONDITION_TEXT));
    }

    @Test
    void everyTableFailingWithMissingModuleAnswers500() throws Exception {
        stubEveryTableFailing(new SapFunctionMissingException(MISSING_MODULE_TEXT));

        mvc.perform(authorized(get(VIEWS)))
                .andExpect(status().isInternalServerError())
                .andExpect(content().contentTypeCompatibleWith(MediaType.APPLICATION_PROBLEM_JSON))
                .andExpect(jsonPath("$.status").value(500))
                .andExpect(jsonPath("$.detail").value("Unexpected error"));
    }

    @Test
    void everyTableFailingWithUnexpectedErrorAnswers500() throws Exception {
        stubEveryTableFailing(new RuntimeException("unexpected failure in this test"));

        mvc.perform(authorized(get(VIEWS)))
                .andExpect(status().isInternalServerError())
                .andExpect(content().contentTypeCompatibleWith(MediaType.APPLICATION_PROBLEM_JSON))
                .andExpect(jsonPath("$.status").value(500))
                .andExpect(jsonPath("$.detail").value("Unexpected error"));
    }

    @Test
    void noTablesAnswersEmptyLists() throws Exception {
        when(odpConnector.listViews()).thenReturn(new ViewListing(List.of(), List.of(), 0));

        mvc.perform(authorized(get(VIEWS)))
                .andExpect(status().isOk())
                .andExpect(content().json("{\"views\":[],\"failures\":[]}", true));
    }
}
