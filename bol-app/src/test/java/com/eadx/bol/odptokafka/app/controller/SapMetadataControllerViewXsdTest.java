package com.eadx.bol.odptokafka.app.controller;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayInputStream;
import java.nio.charset.StandardCharsets;

import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.content;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

/**
 * The XSD of one view is served only for a configured view, with the SAP boundary ({@code OdpViewXsd}) as
 * a double.
 */
class SapMetadataControllerViewXsdTest extends RestSliceTest {

    private static final String SECOND_SAP_VIEW = "ZROUTE_SECOND$E";
    private static final String NOT_CONFIGURED_VIEW = "NOTCONFIGURED";
    private static final String XSD_TEXT = "<xs:schema/>";
    private static final String UNKNOWN_TABLE = "NOSUCHTABLE";

    @Test
    @DisplayName("the XSD of a view that is not configured answers 404 without a SAP call")
    void notConfiguredViewAnswers404() throws Exception {
        when(odpViewXsd.fetchXsd(anyString()))
                .thenAnswer(invocation -> new ByteArrayInputStream(XSD_TEXT.getBytes(StandardCharsets.UTF_8)));

        mvc.perform(authorized(get("/api/odp/views/{viewName}/xsd", NOT_CONFIGURED_VIEW)))
                .andExpect(status().isNotFound());

        verify(odpViewXsd, never()).fetchXsd(anyString());
    }

    @Test
    @DisplayName("the XSD of a configured view is fetched")
    void configuredViewIsFetched() throws Exception {
        when(odpViewXsd.fetchXsd(SECOND_SAP_VIEW))
                .thenAnswer(invocation -> new ByteArrayInputStream(XSD_TEXT.getBytes(StandardCharsets.UTF_8)));

        mvc.perform(authorized(get("/api/odp/views/{viewName}/xsd", SECOND_SAP_VIEW)))
                .andExpect(status().isOk())
                .andExpect(content().bytes(XSD_TEXT.getBytes(StandardCharsets.UTF_8)));

        verify(odpViewXsd, times(1)).fetchXsd(SECOND_SAP_VIEW);
    }

    @Test
    @DisplayName("the XSD of an unknown table answers 400 with the unknown-table problem and no SAP call")
    void unknownTableAnswers400() throws Exception {
        String detail = "Unknown table name: " + UNKNOWN_TABLE;

        mvc.perform(authorized(get("/api/odp/tables/{tableName}/xsd", UNKNOWN_TABLE)))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.status").value(400))
                .andExpect(jsonPath("$.title").value("Bad Request"))
                .andExpect(jsonPath("$.detail").value(detail))
                .andExpect(jsonPath("$.message").value(detail))
                .andExpect(jsonPath("$.instance").value("/api/odp/tables/" + UNKNOWN_TABLE + "/xsd"));

        verifyNoInteractions(odpViewXsd);
    }
}
