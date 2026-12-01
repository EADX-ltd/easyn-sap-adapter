package com.eadx.bol.odptokafka.app.controller;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.swagger.v3.oas.annotations.Operation;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.DynamicTest;
import org.junit.jupiter.api.TestFactory;
import org.springdoc.core.configuration.SpringDocConfiguration;
import org.springdoc.core.properties.SpringDocConfigProperties;
import org.springdoc.webmvc.core.configuration.MultipleOpenApiSupportConfiguration;
import org.springdoc.webmvc.core.configuration.SpringDocWebMvcConfiguration;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.boot.actuate.autoconfigure.endpoint.EndpointAutoConfiguration;
import org.springframework.boot.actuate.autoconfigure.endpoint.web.WebEndpointAutoConfiguration;
import org.springframework.boot.actuate.autoconfigure.web.server.ManagementContextAutoConfiguration;
import org.springframework.boot.actuate.autoconfigure.web.servlet.ServletManagementContextAutoConfiguration;
import org.springframework.boot.autoconfigure.ImportAutoConfiguration;
import org.springframework.test.context.TestPropertySource;
import org.springframework.web.method.HandlerMethod;
import org.springframework.web.servlet.mvc.method.annotation.RequestMappingHandlerMapping;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.Iterator;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

/**
 * Every handler of the product carries {@code @Operation}, and the OpenAPI document springdoc serves at
 * {@code /api-docs} gives every operation a summary and declares each status code its handler answers. The expected
 * codes are the status table below, written from the endpoint table of the REST API research and the README route
 * tables, never from the annotations; a code the document declares beyond the table is allowed, and 401, which every
 * route answers, is not listed. The document must list exactly the operations of the table, and its title must name
 * the product. The slice runs with springdoc's configuration added, so the document is the one the application
 * serves for the four controllers. The actuator endpoint and management context configurations are added because
 * the shared properties switch {@code springdoc.show-actuator} on: springdoc then reads the actuator endpoints from
 * the management context, as {@code SpringDocExposureTest} of bol-common sets it up.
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
class OpenApiDescriptionTest extends RestSliceTest {

    private static final String PRODUCT_PACKAGE = "com.eadx.bol.odptokafka.app";
    private static final Set<String> HTTP_METHODS = Set.of("get", "post", "put", "patch", "delete");

    /**
     * Expected status codes per operation, keyed by method and path as springdoc renders them. Source: the endpoint
     * table (rows 1-23, status column) of the REST API research; the routes that replaced an old one carry the old
     * route's codes (README {@code ## REST routes: old and new}); bulk routes answer 202 (README
     * {@code ### Bulk operations and their status}); status routes 200/404; 409 where the handler names the table
     * lock or a running run. {@code GET /api/odp/tables} with and without {@code search} is one operation in the
     * document and holds the codes of both. The request errors of README {@code ## REST API responses} are added
     * where a route answers them: 400 for a mistyped or missing view-creation parameter and for an unknown table
     * on the XSD route, 404 for an absent record key, 413 for an upload over the size limit.
     */
    private static final Map<String, Set<Integer>> STATUS_TABLE = new TreeMap<>(Map.ofEntries(
            // group A
            Map.entry("POST /api/odp/tables/{tableName}/full-loads", Set.of(202, 400, 409, 503)),
            Map.entry("PUT /api/odp/views/{tableName}/fullLoad", Set.of(202, 400, 409, 503)),
            Map.entry("GET /api/odp/full-loads/{id}", Set.of(200, 404)),
            Map.entry("GET /api/odp/fullLoads/{id}", Set.of(200, 404)),
            Map.entry("GET /api/odp/views", Set.of(200, 502, 503)),
            Map.entry("GET /api/odp/tables/{tableName}/view", Set.of(200, 502, 503)),
            Map.entry("GET /api/odp/tables", Set.of(200, 502, 503)),
            Map.entry("GET /api/odp/tables/{searchString}", Set.of(200, 502, 503)),
            Map.entry("POST /api/odp/tables/{tableName}/view", Set.of(200, 400, 502, 503)),
            Map.entry("POST /api/odp/views/{tableName}", Set.of(200, 502, 503)),
            Map.entry("POST /api/odp/views/{tableName}/{isMaster}", Set.of(200, 400, 502, 503)),
            Map.entry("POST /api/odp/views/createAlt", Set.of(200, 400, 502, 503)),
            Map.entry("GET /api/odp/tables/{tableName}/xsd", Set.of(200, 400, 500, 502, 503)),
            Map.entry("GET /api/odp/views/{viewName}/xsd", Set.of(200, 404, 502, 503)),
            Map.entry("GET /api/odp/views/{tableName}/recordCount", Set.of(200, 400, 502, 503)),
            Map.entry("GET /api/odp/tables/{tableName}/record-count", Set.of(200, 400, 502, 503)),
            Map.entry("GET /api/odp/views/xsd", Set.of(200, 502, 503)),
            // group B
            Map.entry("POST /api/odp/tables/{tableName}/resets", Set.of(200, 400, 409, 502, 503)),
            Map.entry("POST /api/odp/views/{tableName}/reset", Set.of(200, 400, 409, 502, 503)),
            Map.entry("POST /api/odp/tables/resets", Set.of(202, 409, 503)),
            Map.entry("POST /api/odp/views/resetAll", Set.of(202, 409, 503)),
            Map.entry("GET /api/odp/operations/{id}", Set.of(200, 404)),
            Map.entry("POST /api/odp/tables/{tableName}/records", Set.of(200, 400, 413, 503)),
            Map.entry("POST /api/odp/views/{tableName}/importCsv", Set.of(200, 400, 413, 503)),
            Map.entry("POST /api/odp/views", Set.of(202, 409, 503)),
            Map.entry("POST /api/odp/maintenance/views/{name}/reset", Set.of(200, 400, 502, 503))));

    @Autowired
    @Qualifier("requestMappingHandlerMapping")
    private RequestMappingHandlerMapping handlerMapping;

    private JsonNode document() throws Exception {
        String body = mvc.perform(withBasic(get("/api-docs"), USER, PASSWORD))
                .andExpect(status().isOk())
                .andReturn().getResponse().getContentAsString();
        return new ObjectMapper().readTree(body);
    }

    /** The operations under {@code /api/**} of the document, keyed as the status table is. */
    static Map<String, JsonNode> apiOperations(JsonNode document) {
        Map<String, JsonNode> operations = new TreeMap<>();
        Iterator<Map.Entry<String, JsonNode>> paths = document.path("paths").fields();
        while (paths.hasNext()) {
            Map.Entry<String, JsonNode> path = paths.next();
            if (!path.getKey().startsWith("/api/")) {
                continue;
            }
            Iterator<Map.Entry<String, JsonNode>> methods = path.getValue().fields();
            while (methods.hasNext()) {
                Map.Entry<String, JsonNode> method = methods.next();
                if (HTTP_METHODS.contains(method.getKey())) {
                    operations.put(method.getKey().toUpperCase(Locale.ROOT) + " " + path.getKey(), method.getValue());
                }
            }
        }
        return operations;
    }

    private List<HandlerMethod> productHandlers() {
        List<HandlerMethod> handlers = new ArrayList<>();
        for (HandlerMethod handler : handlerMapping.getHandlerMethods().values()) {
            if (handler.getBeanType().getPackageName().startsWith(PRODUCT_PACKAGE)
                    && handlers.stream().noneMatch(known -> known.getMethod().equals(handler.getMethod()))) {
                handlers.add(handler);
            }
        }
        handlers.sort(Comparator.comparing(OpenApiDescriptionTest::handlerName));
        return handlers;
    }

    /** {@code Class#method(ParamType, …)}: the parameter types tell overloads apart. */
    private static String handlerName(HandlerMethod handler) {
        String parameters = Arrays.stream(handler.getMethod().getParameterTypes())
                .map(Class::getSimpleName)
                .collect(Collectors.joining(", "));
        return handler.getBeanType().getSimpleName() + "#" + handler.getMethod().getName() + "(" + parameters + ")";
    }

    @TestFactory
    @DisplayName("OpenAPI every handler has @Operation")
    Stream<DynamicTest> everyHandlerHasAnOperation() {
        return productHandlers().stream().map(handler -> DynamicTest.dynamicTest(
                "OpenAPI handler " + handlerName(handler) + " has @Operation",
                () -> assertThat(handler.hasMethodAnnotation(Operation.class))
                        .withFailMessage("handler " + handlerName(handler) + " has no @Operation")
                        .isTrue()));
    }

    @TestFactory
    @DisplayName("OpenAPI every operation of the status table has a summary and declares its codes")
    Stream<DynamicTest> everyOperationHasASummaryAndItsCodes() throws Exception {
        Map<String, JsonNode> operations = apiOperations(document());
        return STATUS_TABLE.entrySet().stream().map(entry -> DynamicTest.dynamicTest(
                "OpenAPI " + entry.getKey() + " has a summary and declares " + new TreeSet<>(entry.getValue()),
                () -> {
                    JsonNode operation = operations.get(entry.getKey());
                    assertThat(operation)
                            .withFailMessage("the document has no operation " + entry.getKey())
                            .isNotNull();
                    assertThat(operation.path("summary").asText(""))
                            .withFailMessage("operation " + entry.getKey() + " has no summary")
                            .isNotBlank();
                    Set<Integer> missing = new TreeSet<>();
                    for (int code : entry.getValue()) {
                        if (!operation.path("responses").has(Integer.toString(code))) {
                            missing.add(code);
                        }
                    }
                    assertThat(missing)
                            .withFailMessage("operation " + entry.getKey() + " does not declare " + missing)
                            .isEmpty();
                }));
    }

    @TestFactory
    @DisplayName("OpenAPI document lists only operations of the status table")
    Stream<DynamicTest> documentListsOnlyTableOperations() throws Exception {
        Set<String> listed = apiOperations(document()).keySet();
        return Stream.of(DynamicTest.dynamicTest("OpenAPI document lists only operations of the status table",
                () -> assertThat(listed)
                        .withFailMessage("operations without a status-table entry: "
                                + listed.stream().filter(key -> !STATUS_TABLE.containsKey(key)).toList())
                        .isSubsetOf(STATUS_TABLE.keySet())));
    }

    @TestFactory
    @DisplayName("OpenAPI title names the product")
    Stream<DynamicTest> titleNamesTheProduct() throws Exception {
        String title = document().path("info").path("title").asText("");
        return Stream.of(DynamicTest.dynamicTest("OpenAPI title names the product",
                () -> assertThat(title)
                        .withFailMessage("OpenAPI title '" + title + "' does not name BOL")
                        .contains("BOL")));
    }
}
