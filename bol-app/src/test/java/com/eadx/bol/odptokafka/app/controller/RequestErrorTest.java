package com.eadx.bol.odptokafka.app.controller;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.http.HttpHeaders;
import org.springframework.http.MediaType;
import org.springframework.mock.web.MockMultipartFile;
import org.springframework.test.web.servlet.ResultActions;

import static org.hamcrest.Matchers.containsString;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.multipart;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.content;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

/**
 * Requests the framework rejects, an unknown table and the two
 * empty-input uploads answer their 4xx with an RFC 9457 problem body that keeps a {@code message} property and,
 * for a parameter or part error, names the parameter. Every request carries the operator's credentials, so no
 * answer comes from the security chain.
 */
class RequestErrorTest extends RestSliceTest {

    private static final String RECORDS = "/api/odp/tables/" + SAMPLE + "/records";

    @Test
    @DisplayName("a path flag that is not a boolean answers 400 naming isMaster")
    void mistypedPathFlagAnswers400() throws Exception {
        String path = "/api/odp/views/" + SAMPLE + "/notabool";
        expectProblem(mvc.perform(authorized(post(path))), 400, path, "isMaster");
    }

    @Test
    @DisplayName("a missing query parameter answers 400 naming tableName")
    void missingQueryParameterAnswers400() throws Exception {
        String path = "/api/odp/views/createAlt";
        expectProblem(mvc.perform(authorized(post(path).param("isMaster", "true"))), 400, path, "tableName");
    }

    @Test
    @DisplayName("a CSV import without the part file answers 400 naming file")
    void missingFilePartAnswers400() throws Exception {
        expectProblem(mvc.perform(authorized(multipart(RECORDS))), 400, RECORDS, "file");
    }

    @Test
    @DisplayName("an Accept header the JSON route cannot serve answers 406")
    void unacceptableMediaTypeAnswers406() throws Exception {
        mvc.perform(authorized(get("/api/odp/views").header(HttpHeaders.ACCEPT, MediaType.APPLICATION_XML_VALUE)))
                .andExpect(status().is(406));
    }

    @Test
    @DisplayName("an unmapped path under /api answers 404")
    void unmappedPathAnswers404() throws Exception {
        String path = "/api/unmapped";
        expectProblem(mvc.perform(authorized(get(path))), 404, path, null);
    }

    @Test
    @DisplayName("the XSD of an unknown table answers 400")
    void unknownTableXsdAnswers400() throws Exception {
        String path = "/api/odp/tables/UNKNOWN/xsd";
        expectProblem(mvc.perform(authorized(get(path))), 400, path, null)
                .andExpect(jsonPath("$.detail").value("Unknown table name: UNKNOWN"));
    }

    @Test
    @DisplayName("a CSV import with an empty part file answers 400 with a problem body naming file")
    void emptyFileAnswersProblemDetail() throws Exception {
        MockMultipartFile empty = new MockMultipartFile("file", "empty.csv", "text/csv", new byte[0]);
        expectProblem(mvc.perform(authorized(multipart(RECORDS).file(empty))), 400, RECORDS, null)
                .andExpect(jsonPath("$.detail", containsString("file")));
    }

    private static ResultActions expectProblem(ResultActions result, int status, String path, String parameter)
            throws Exception {
        result.andExpect(status().is(status))
                .andExpect(content().contentTypeCompatibleWith(MediaType.APPLICATION_PROBLEM_JSON))
                .andExpect(jsonPath("$.status").value(status))
                .andExpect(jsonPath("$.title").exists())
                .andExpect(jsonPath("$.instance").value(path))
                .andExpect(jsonPath("$.message").exists());
        if (parameter != null) {
            result.andExpect(jsonPath("$.parameter").value(parameter));
        }
        return result;
    }
}
