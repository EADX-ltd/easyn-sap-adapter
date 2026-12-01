package com.eadx.bol.odptokafka.app.controller;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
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
import org.springframework.boot.autoconfigure.condition.ConditionalOnExpression;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.test.context.TestPropertySource;
import org.springframework.util.ClassUtils;
import org.springframework.web.bind.annotation.RequestMethod;
import org.springframework.web.method.HandlerMethod;
import org.springframework.web.servlet.mvc.method.RequestMappingInfo;
import org.springframework.web.servlet.mvc.method.annotation.RequestMappingHandlerMapping;

import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Iterator;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

/**
 * The routes of the product are pinned, so that a change of a controller can be shown to change no route.
 * The first test lists every handler mapping of a product controller, one line per method
 * and pattern, with its parameter, produces and consumes conditions, the {@code @ConditionalOnProperty} (and
 * {@code @ConditionalOnExpression}) of its controller and whether it carries {@code @DeprecatedRoute}. The second
 * lists every operation of the {@code /api-docs} document under {@code /api/} with its parameters, request-body media
 * types and response codes. Controller class, handler name, {@code operationId} and {@code tags} are left out on
 * purpose: they change with the class a handler lives in. Each run writes its list to {@code target/routes/} and
 * compares it with the checked-in resource of the same name under {@code routes/}; a mismatch names the lines
 * missing and the lines added.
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
class RouteSnapshotTest extends RestSliceTest {

    private static final String PRODUCT_PACKAGE = "com.eadx.bol.odptokafka.app";
    private static final Set<String> HTTP_METHODS = Set.of("get", "post", "put", "patch", "delete", "head",
            "options", "trace");
    private static final String HANDLER_MAPPINGS = "handler-mappings.txt";
    private static final String API_DOCS_OPERATIONS = "api-docs-operations.txt";

    @Autowired
    @Qualifier("requestMappingHandlerMapping")
    private RequestMappingHandlerMapping handlerMapping;

    @Test
    @DisplayName("handler mappings match routes/handler-mappings.txt")
    void handlerMappingsMatchTheBaseline() throws IOException {
        List<String> lines = new ArrayList<>();
        for (Map.Entry<RequestMappingInfo, HandlerMethod> entry : handlerMapping.getHandlerMethods().entrySet()) {
            Class<?> controller = ClassUtils.getUserClass(entry.getValue().getBeanType());
            if (!controller.getPackageName().startsWith(PRODUCT_PACKAGE)) {
                continue;
            }
            RequestMappingInfo info = entry.getKey();
            Set<RequestMethod> methods = info.getMethodsCondition().getMethods();
            List<String> methodNames = methods.isEmpty() ? List.of("ANY")
                    : methods.stream().map(RequestMethod::name).toList();
            String conditions = " params=" + joined(info.getParamsCondition().getExpressions())
                    + " produces=" + joined(info.getProducesCondition().getProducibleMediaTypes())
                    + " consumes=" + joined(info.getConsumesCondition().getConsumableMediaTypes())
                    + " condition=" + condition(controller)
                    + " deprecated=" + entry.getValue().hasMethodAnnotation(DeprecatedRoute.class);
            for (String pattern : info.getPatternValues()) {
                for (String method : methodNames) {
                    lines.add(method + " " + pattern + conditions);
                }
            }
        }
        assertMatchesBaseline(HANDLER_MAPPINGS, lines);
    }

    @Test
    @DisplayName("API document operations match routes/api-docs-operations.txt")
    void apiDocumentOperationsMatchTheBaseline() throws Exception {
        String body = mvc.perform(withBasic(get("/api-docs"), USER, PASSWORD))
                .andExpect(status().isOk())
                .andReturn().getResponse().getContentAsString();
        JsonNode document = new ObjectMapper().readTree(body);

        List<String> lines = new ArrayList<>();
        Iterator<Map.Entry<String, JsonNode>> paths = document.path("paths").fields();
        while (paths.hasNext()) {
            Map.Entry<String, JsonNode> path = paths.next();
            if (!path.getKey().startsWith("/api/")) {
                continue;
            }
            Iterator<Map.Entry<String, JsonNode>> operations = path.getValue().fields();
            while (operations.hasNext()) {
                Map.Entry<String, JsonNode> operation = operations.next();
                if (HTTP_METHODS.contains(operation.getKey())) {
                    lines.add(operation.getKey().toUpperCase(Locale.ROOT) + " " + path.getKey() + operationLine(operation.getValue()));
                }
            }
        }
        assertMatchesBaseline(API_DOCS_OPERATIONS, lines);
    }

    private static String operationLine(JsonNode operation) {
        List<String> parameters = new ArrayList<>();
        for (JsonNode parameter : operation.path("parameters")) {
            parameters.add(parameter.path("in").asText() + ":" + parameter.path("name").asText() + ":"
                    + parameter.path("required").asBoolean(false));
        }
        List<String> requestBody = new ArrayList<>();
        operation.path("requestBody").path("content").fieldNames().forEachRemaining(requestBody::add);
        List<String> responses = new ArrayList<>();
        operation.path("responses").fieldNames().forEachRemaining(responses::add);
        return " parameters=" + joined(parameters) + " requestBody=" + joined(requestBody)
                + " responses=" + joined(responses);
    }

    private static String condition(Class<?> controller) {
        List<String> conditions = new ArrayList<>();
        ConditionalOnProperty property = controller.getAnnotation(ConditionalOnProperty.class);
        if (property != null) {
            String[] names = property.name().length > 0 ? property.name() : property.value();
            String prefix = property.prefix().isEmpty() ? "" : property.prefix() + ".";
            for (String name : names) {
                conditions.add(prefix + name + "=" + property.havingValue());
            }
        }
        ConditionalOnExpression expression = controller.getAnnotation(ConditionalOnExpression.class);
        if (expression != null) {
            conditions.add("expression:" + expression.value());
        }
        return conditions.isEmpty() ? "-" : String.join(",", new TreeSet<>(conditions));
    }

    private static String joined(Collection<?> values) {
        return String.join(",", new TreeSet<>(values.stream().map(String::valueOf).toList()));
    }

    private static void assertMatchesBaseline(String file, List<String> lines) throws IOException {
        List<String> actual = lines.stream().sorted().toList();
        Path written = Path.of("target", "routes", file);
        Files.createDirectories(written.getParent());
        Files.write(written, actual, StandardCharsets.UTF_8);

        List<String> expected = resourceLines("/routes/" + file);
        assertThat(expected).as("baseline routes/%s (copy target/routes/%s into src/test/resources/routes)",
                file, file).isNotEmpty();

        TreeSet<String> missing = new TreeSet<>(expected);
        missing.removeAll(actual);
        TreeSet<String> added = new TreeSet<>(actual);
        added.removeAll(expected);
        assertThat(actual)
                .as("routes/%s: lines missing %s, lines added %s", file, missing, added)
                .isEqualTo(expected);
    }

    private static List<String> resourceLines(String resource) throws IOException {
        try (InputStream in = RouteSnapshotTest.class.getResourceAsStream(resource)) {
            if (in == null) {
                return List.of();
            }
            return Stream.of(new String(in.readAllBytes(), StandardCharsets.UTF_8).split("\n"))
                    .filter(line -> !line.isBlank())
                    .toList();
        }
    }
}
