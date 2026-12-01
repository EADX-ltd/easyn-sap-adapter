package com.eadx.bol.odptokafka.app.controller;

import com.fasterxml.jackson.databind.JsonNode;
import org.junit.jupiter.api.DynamicTest;
import org.junit.jupiter.api.TestFactory;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Swagger UI groups the operations by resource. Every operation of the OpenAPI document carries exactly one
 * tag, the resource group {@link HandlerStatusTable} names for it; the document lists exactly the operations of the
 * table; the tags in use are the seven groups, and each is declared at the top level with a description.
 */
class OpenApiTagsTest extends OpenApiDocumentSliceTest {

    @TestFactory
    Stream<DynamicTest> tags() throws Exception {
        JsonNode document = document();
        Map<String, JsonNode> operations = operations(document);
        List<DynamicTest> tests = new ArrayList<>();
        for (HandlerStatusTable.Row row : HandlerStatusTable.ROWS) {
            JsonNode operation = operations.get(row.operation());
            tests.add(DynamicTest.dynamicTest("OpenAPI tags " + row.operation() + " has exactly the tag " + row.tag(),
                    () -> {
                        assertThat(operation).as(row.operation() + " is in the document").isNotNull();
                        assertThat(tagsOf(operation)).as("tags of " + row.operation()).containsExactly(row.tag());
                    }));
        }
        tests.add(DynamicTest.dynamicTest("OpenAPI tags document lists exactly the operations of the handler table",
                () -> assertThat(operations.keySet()).as("operations of the document")
                        .containsExactlyInAnyOrderElementsOf(HandlerStatusTable.ROWS.stream()
                                .map(HandlerStatusTable.Row::operation).toList())));
        tests.add(DynamicTest.dynamicTest(
                "OpenAPI tags the tag set is the seven resource groups, each with a description", () -> {
                    Set<String> used = operations.values().stream().flatMap(operation -> tagsOf(operation).stream())
                            .collect(Collectors.toCollection(TreeSet::new));
                    assertThat(used).as("tags in use").containsExactlyInAnyOrderElementsOf(HandlerStatusTable.TAGS);
                    Map<String, String> declared = new TreeMap<>();
                    document.path("tags").forEach(tag -> declared.put(tag.path("name").asText(),
                            tag.path("description").asText()));
                    for (String tag : HandlerStatusTable.TAGS) {
                        assertThat(declared.get(tag)).as("description of the declared tag " + tag).isNotBlank();
                    }
                }));
        return tests.stream();
    }

    private static List<String> tagsOf(JsonNode operation) {
        List<String> tags = new ArrayList<>();
        operation.path("tags").forEach(tag -> tags.add(tag.asText()));
        return tags;
    }
}
