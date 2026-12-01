package com.eadx.bol.odptokafka.app.controller;

import com.jayway.jsonpath.JsonPath;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.MvcResult;
import org.springframework.test.web.servlet.request.MockHttpServletRequestBuilder;

import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

/**
 * A state-changing request a cross-site form could forge (no {@code X-Requested-With} header, no JSON
 * Content-Type) is refused with 403 before any handler, even with valid operator credentials; either marker lets
 * it through. The handler of {@code resetAll} is observed through the table service doubles it resets; it answers
 * 202 and resets in the background, so a passing request is followed by a wait for its operation to end.
 */
class CsrfProtectionTest extends RestSliceTest {

    private static final String RESET_ALL = "/api/odp/views/resetAll";

    @Autowired
    OperationExecutor operationExecutor;

    /** The operator's credentials and nothing else: what a forged form from another site carries. */
    private static MockHttpServletRequestBuilder operatorPost() {
        return withBasic(post(RESET_ALL), USER, PASSWORD);
    }

    @Test
    @DisplayName("a form POST to resetAll without a marker is refused")
    void formPostWithoutMarkerIsRefused() throws Exception {
        mvc.perform(operatorPost().contentType(MediaType.APPLICATION_FORM_URLENCODED))
                .andExpect(status().isForbidden());

        verify(sampleService, never()).resetDelta();
        verify(secondService, never()).resetDelta();
    }

    @Test
    @DisplayName("the same POST with X-Requested-With passes")
    void postWithHeaderPasses() throws Exception {
        awaitOperation(mvc.perform(operatorPost().contentType(MediaType.APPLICATION_FORM_URLENCODED)
                        .header("X-Requested-With", "XMLHttpRequest"))
                .andExpect(status().isAccepted())
                .andReturn());

        verify(sampleService, times(1)).resetDelta();
        verify(secondService, times(1)).resetDelta();
    }

    @Test
    @DisplayName("the same POST as JSON passes")
    void jsonPostPasses() throws Exception {
        awaitOperation(mvc.perform(operatorPost().contentType(MediaType.APPLICATION_JSON))
                .andExpect(status().isAccepted())
                .andReturn());

        verify(sampleService, times(1)).resetDelta();
        verify(secondService, times(1)).resetDelta();
    }

    private void awaitOperation(MvcResult accepted) throws Exception {
        String id = JsonPath.read(accepted.getResponse().getContentAsString(), "$.id");
        operationExecutor.completion(id).get(5, TimeUnit.SECONDS);
    }
}
