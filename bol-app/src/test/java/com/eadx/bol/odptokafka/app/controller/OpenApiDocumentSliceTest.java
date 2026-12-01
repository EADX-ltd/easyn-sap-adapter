package com.eadx.bol.odptokafka.app.controller;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.DynamicTest;
import org.springdoc.core.configuration.SpringDocConfiguration;
import org.springdoc.core.properties.SpringDocConfigProperties;
import org.springdoc.webmvc.core.configuration.MultipleOpenApiSupportConfiguration;
import org.springdoc.webmvc.core.configuration.SpringDocWebMvcConfiguration;
import org.springframework.boot.actuate.autoconfigure.endpoint.EndpointAutoConfiguration;
import org.springframework.boot.actuate.autoconfigure.endpoint.web.WebEndpointAutoConfiguration;
import org.springframework.boot.actuate.autoconfigure.web.server.ManagementContextAutoConfiguration;
import org.springframework.boot.actuate.autoconfigure.web.servlet.ServletManagementContextAutoConfiguration;
import org.springframework.boot.autoconfigure.ImportAutoConfiguration;
import org.springframework.test.context.TestPropertySource;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

/**
 * The web slice with springdoc added, as {@link OpenApiDescriptionTest} sets it up: the OpenAPI document the
 * application serves at {@code /api-docs} for its controllers, read as JSON. The actuator endpoint and management
 * context configurations are there because the shared properties switch {@code springdoc.show-actuator} on.
 * Subclasses compare the document with {@link HandlerStatusTable}.
 */
@ImportAutoConfiguration({
        EndpointAutoConfiguration.class,
        WebEndpointAutoConfiguration.class,
        ManagementContextAutoConfiguration.class,
        ServletManagementContextAutoConfiguration.class,
        SpringDocConfiguration.class,
        SpringDocConfigProperties.class,
        SpringDocWebMvcConfiguration.class,
        MultipleOpenApiSupportConfiguration.class})
@TestPropertySource(properties = "springdoc.api-docs.path=/api-docs")
abstract class OpenApiDocumentSliceTest extends RestSliceTest {

    /** The OpenAPI document as the slice serves it. */
    JsonNode document() throws Exception {
        String body = mvc.perform(withBasic(get("/api-docs"), USER, PASSWORD))
                .andExpect(status().isOk())
                .andReturn().getResponse().getContentAsString();
        return new ObjectMapper().readTree(body);
    }

    /** The operations under {@code /api/**} of the document, keyed by method and path as the table is. */
    static Map<String, JsonNode> operations(JsonNode document) {
        return OpenApiDescriptionTest.apiOperations(document);
    }

    /** The numeric response codes an operation declares; a {@code default} response is not a code. */
    static Set<Integer> codes(JsonNode operation) {
        Set<Integer> codes = new TreeSet<>();
        operation.path("responses").fieldNames().forEachRemaining(code -> {
            if (code.matches("\\d{3}")) {
                codes.add(Integer.valueOf(code));
            }
        });
        return codes;
    }

    /**
     * One test per row: the operation declares exactly the row's codes; a failure names the operation and the
     * missing and extra codes.
     */
    static List<DynamicTest> declaresExactly(List<HandlerStatusTable.Row> rows, Map<String, JsonNode> operations) {
        List<DynamicTest> tests = new ArrayList<>();
        for (HandlerStatusTable.Row row : rows) {
            Set<Integer> expected = new TreeSet<>(row.codes());
            tests.add(DynamicTest.dynamicTest("OpenAPI responses " + row.operation() + " declares exactly " + expected,
                    () -> {
                        JsonNode operation = operations.get(row.operation());
                        assertThat(operation).as(row.operation() + " is in the document").isNotNull();
                        Set<Integer> declared = codes(operation);
                        Set<Integer> missing = new TreeSet<>(expected);
                        missing.removeAll(declared);
                        Set<Integer> extra = new TreeSet<>(declared);
                        extra.removeAll(expected);
                        assertThat(declared).as(row.operation() + ": missing " + missing + ", extra " + extra)
                                .isEqualTo(expected);
                    }));
        }
        return tests;
    }
}
