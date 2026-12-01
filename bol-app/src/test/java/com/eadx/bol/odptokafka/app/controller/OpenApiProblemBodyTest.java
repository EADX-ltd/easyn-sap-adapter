package com.eadx.bol.odptokafka.app.controller;

import com.fasterxml.jackson.databind.JsonNode;
import org.junit.jupiter.api.DynamicTest;
import org.junit.jupiter.api.TestFactory;

import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.fail;

/**
 * Every error response of the OpenAPI document describes the RFC 9457 body {@code ControllerExceptionHandler}
 * writes. Per operation of {@link HandlerStatusTable}, each response with a code of 400 or more has content, and
 * every media type of it references the schema {@code ProblemDetail}; every operation lists 406 for an unacceptable
 * {@code Accept} header. The schema carries the RFC 9457 fields and the product's {@code message}, the property names
 * {@code ControllerExceptionHandler} documents.
 */
class OpenApiProblemBodyTest extends OpenApiDocumentSliceTest {

    private static final String PROBLEM_REF = "#/components/schemas/ProblemDetail";
    private static final Set<String> PROBLEM_FIELDS = Set.of("type", "title", "status", "detail", "instance",
            "message");

    @TestFactory
    Stream<DynamicTest> problemBody() throws Exception {
        JsonNode document = document();
        Map<String, JsonNode> operations = operations(document);
        List<DynamicTest> tests = new ArrayList<>();
        for (HandlerStatusTable.Row row : HandlerStatusTable.ROWS) {
            JsonNode operation = operations.get(row.operation());
            tests.add(DynamicTest.dynamicTest("OpenAPI problem body " + row.operation()
                    + " references ProblemDetail for every 4xx/5xx", () -> assertProblemBodies(row, operation)));
            tests.add(DynamicTest.dynamicTest("OpenAPI 406 " + row.operation() + " lists 406", () -> {
                assertThat(operation).as(row.operation() + " is in the document").isNotNull();
                assertThat(codes(operation)).as(row.operation() + " does not list 406").contains(406);
            }));
        }
        tests.add(DynamicTest.dynamicTest(
                "OpenAPI problem body schema ProblemDetail has type, title, status, detail, instance, message", () -> {
                    JsonNode properties = document.path("components").path("schemas").path("ProblemDetail")
                            .path("properties");
                    Set<String> names = new TreeSet<>();
                    properties.fieldNames().forEachRemaining(names::add);
                    assertThat(names).as("properties of components.schemas.ProblemDetail")
                            .containsAll(PROBLEM_FIELDS);
                }));
        return tests.stream();
    }

    private static void assertProblemBodies(HandlerStatusTable.Row row, JsonNode operation) {
        assertThat(operation).as(row.operation() + " is in the document").isNotNull();
        Iterator<Map.Entry<String, JsonNode>> responses = operation.path("responses").fields();
        while (responses.hasNext()) {
            Map.Entry<String, JsonNode> response = responses.next();
            if (!response.getKey().matches("\\d{3}") || Integer.parseInt(response.getKey()) < 400) {
                continue;
            }
            String what = row.operation() + " response " + response.getKey();
            JsonNode content = response.getValue().path("content");
            if (content.isEmpty()) {
                fail(what + " has no ProblemDetail reference: no content");
            }
            content.fields().forEachRemaining(media -> assertThat(media.getValue().path("schema").path("$ref")
                    .asText()).as(what + " has no ProblemDetail reference (" + media.getKey() + ")")
                    .isEqualTo(PROBLEM_REF));
        }
    }
}
