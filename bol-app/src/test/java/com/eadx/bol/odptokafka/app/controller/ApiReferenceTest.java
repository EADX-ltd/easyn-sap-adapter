package com.eadx.bol.odptokafka.app.controller;

import io.swagger.v3.oas.annotations.responses.ApiResponse;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.DynamicTest;
import org.junit.jupiter.api.TestFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.web.bind.annotation.RequestMethod;
import org.springframework.web.method.HandlerMethod;
import org.springframework.web.servlet.mvc.condition.NameValueExpression;
import org.springframework.web.servlet.mvc.method.RequestMappingInfo;
import org.springframework.web.servlet.mvc.method.annotation.RequestMappingHandlerMapping;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The README section {@code ## API reference} has one row per endpoint the product maps, every row names a
 * mapped endpoint, and every row's {@code curl} example sends the row's method to the row's path. The mappings are
 * read from the handler mapping, as {@link EndpointSecurityTest} reads them, so a new endpoint without a row, or a
 * row whose endpoint was removed or renamed, fails here. A key is the HTTP method and the path with every path
 * variable written as {@code {}}, plus {@code ?<name>} for each parameter a mapping requires by its {@code params}
 * condition; in a {@code curl} URL the {@code <…>} placeholder segments stand for the path variables and the query is
 * not part of the key. Every row's Status codes equal the {@code @ApiResponse} codes of its handler method,
 * which are the authority. The README is read from the repository root, one level above the module.
 */
class ApiReferenceTest extends RestSliceTest {

    private static final String PRODUCT_PACKAGE = "com.eadx.bol.odptokafka.app";
    private static final Path README = Path.of("..", "README.md");
    private static final String SECTION = "## API reference";
    private static final Pattern PATH_VARIABLE = Pattern.compile("\\{[^}]*}");
    private static final Pattern PLACEHOLDER = Pattern.compile("<[^>/]*>");
    private static final Pattern HTTP_METHOD = Pattern.compile("GET|POST|PUT|PATCH|DELETE");
    private static final Pattern CURL_METHOD = Pattern.compile("\\s-X\\s+([A-Z]+)\\s");
    private static final Pattern CURL_URL = Pattern.compile("'https://<host>([^'?]*)(\\?[^']*)?'");
    private static final int STATUS_CELL = 4;
    private static final int EXAMPLE_CELL = 5;

    @Autowired
    @Qualifier("requestMappingHandlerMapping")
    private RequestMappingHandlerMapping handlerMapping;

    private record Mapping(String method, String pattern, String key, List<String> statusCodes) {
    }

    private record Row(String method, String path, String key, List<String> statusCodes, String example) {

        /** The row's key without the {@code ?<name>} of a {@code params} condition: what a curl URL path maps to. */
        String pathKey() {
            int query = key.indexOf('?');
            return query < 0 ? key : key.substring(0, query);
        }
    }

    private List<Mapping> productMappings() {
        List<Mapping> mappings = new ArrayList<>();
        for (Map.Entry<RequestMappingInfo, HandlerMethod> entry : handlerMapping.getHandlerMethods().entrySet()) {
            if (!entry.getValue().getBeanType().getPackageName().startsWith(PRODUCT_PACKAGE)) {
                continue;
            }
            Set<RequestMethod> methods = entry.getKey().getMethodsCondition().getMethods();
            Set<RequestMethod> sent = methods.isEmpty() ? Set.of(RequestMethod.GET) : methods;
            String params = entry.getKey().getParamsCondition().getExpressions().stream()
                    .map(NameValueExpression::getName)
                    .sorted()
                    .map(name -> "?" + name)
                    .collect(Collectors.joining());
            List<String> statusCodes = Arrays.stream(
                            entry.getValue().getMethod().getAnnotationsByType(ApiResponse.class))
                    .map(ApiResponse::responseCode)
                    .sorted()
                    .toList();
            for (String pattern : entry.getKey().getPatternValues()) {
                String path = pattern.startsWith("/") ? pattern : "/" + pattern;
                for (RequestMethod method : sent) {
                    mappings.add(new Mapping(method.name(), path + params, key(method.name(), path) + params,
                            statusCodes));
                }
            }
        }
        mappings.sort(Comparator.comparing(Mapping::pattern).thenComparing(Mapping::method));
        return mappings;
    }

    private static String key(String method, String path) {
        return method + " " + PATH_VARIABLE.matcher(path).replaceAll("{}");
    }

    private static List<Row> readmeRows() throws IOException {
        List<String> lines = Files.readAllLines(README);
        int start = lines.indexOf(SECTION);
        List<Row> rows = new ArrayList<>();
        if (start < 0) {
            return rows;
        }
        for (String line : lines.subList(start + 1, lines.size())) {
            if (line.startsWith("## ")) {
                break;
            }
            if (!line.startsWith("| ")) {
                continue;
            }
            String[] cells = line.split("\\|", -1);
            if (cells.length <= EXAMPLE_CELL || !HTTP_METHOD.matcher(cell(cells[1])).matches()) {
                continue;
            }
            String method = cell(cells[1]);
            String path = cell(cells[2]);
            rows.add(new Row(method, path, key(method, path), statusCodes(cell(cells[STATUS_CELL])),
                    cell(cells[EXAMPLE_CELL])));
        }
        return rows;
    }

    /** The comma-separated codes of a Status-codes cell, sorted. */
    private static List<String> statusCodes(String cell) {
        return Arrays.stream(cell.split(","))
                .map(String::strip)
                .filter(code -> !code.isEmpty())
                .sorted()
                .toList();
    }

    /** The cell's text without the surrounding blanks and inline-code backticks. */
    private static String cell(String raw) {
        String text = raw.strip();
        if (text.length() >= 2 && text.startsWith("`") && text.endsWith("`")) {
            text = text.substring(1, text.length() - 1);
        }
        return text;
    }

    @TestFactory
    @DisplayName("API reference every mapping has a README row")
    Stream<DynamicTest> everyMappingHasAReadmeRow() throws IOException {
        List<String> rowKeys = readmeRows().stream().map(Row::key).toList();
        return productMappings().stream().map(mapping -> DynamicTest.dynamicTest(
                "API reference " + mapping.method() + " " + mapping.pattern() + " has a README row",
                () -> {
                    long rows = rowKeys.stream().filter(mapping.key()::equals).count();
                    assertThat(rows)
                            .withFailMessage(rows == 0
                                    ? "no README row for " + mapping.method() + " " + mapping.pattern()
                                    : rows + " README rows for " + mapping.method() + " " + mapping.pattern())
                            .isEqualTo(1);
                }));
    }

    @TestFactory
    @DisplayName("API reference every README row names a mapping")
    Stream<DynamicTest> everyReadmeRowNamesAMapping() throws IOException {
        Set<String> mappingKeys = productMappings().stream().map(Mapping::key).collect(Collectors.toSet());
        return readmeRows().stream().map(row -> DynamicTest.dynamicTest(
                "API reference row " + row.method() + " " + row.path() + " names a mapping",
                () -> assertThat(mappingKeys)
                        .withFailMessage("README row " + row.method() + " " + row.path() + " names no mapping")
                        .contains(row.key())));
    }

    @TestFactory
    @DisplayName("API reference every README row has a curl whose path and method are mapped")
    Stream<DynamicTest> everyReadmeRowHasAMappedCurl() throws IOException {
        Set<String> mappedPathKeys = productMappings().stream()
                .map(mapping -> new Row(mapping.method(), mapping.pattern(), mapping.key(), List.of(), "").pathKey())
                .collect(Collectors.toSet());
        return readmeRows().stream().map(row -> DynamicTest.dynamicTest(
                "API reference row " + row.method() + " " + row.path() + " has a curl whose path and method are mapped",
                () -> {
                    assertThat(row.example())
                            .withFailMessage("row " + row.method() + " " + row.path() + " has no curl example")
                            .startsWith("curl ");
                    Matcher methodOption = CURL_METHOD.matcher(row.example());
                    String curlMethod = methodOption.find() ? methodOption.group(1) : "GET";
                    assertThat(curlMethod)
                            .withFailMessage("curl of row " + row.method() + " " + row.path() + " sends " + curlMethod)
                            .isEqualTo(row.method());
                    Matcher url = CURL_URL.matcher(row.example());
                    assertThat(url.find())
                            .withFailMessage("curl of row " + row.method() + " " + row.path()
                                    + " has no URL 'https://<host>/…'")
                            .isTrue();
                    String curlKey = curlMethod + " " + PLACEHOLDER.matcher(url.group(1)).replaceAll("{}");
                    assertThat(mappedPathKeys)
                            .withFailMessage("curl " + curlKey + " of row " + row.path() + " names no mapping")
                            .contains(curlKey);
                    assertThat(curlKey)
                            .withFailMessage("curl " + curlKey + " is not the path of row " + row.path())
                            .isEqualTo(row.pathKey());
                }));
    }

    @TestFactory
    @DisplayName("API reference every README row's status codes equal its handler's @ApiResponse codes")
    Stream<DynamicTest> everyReadmeRowHasItsHandlersStatusCodes() throws IOException {
        Map<String, List<String>> handlerCodes = productMappings().stream()
                .collect(Collectors.toMap(Mapping::key, Mapping::statusCodes, (first, second) -> first));
        return readmeRows().stream().map(row -> DynamicTest.dynamicTest(
                "API reference row " + row.method() + " " + row.path() + " status codes",
                () -> {
                    List<String> expected = handlerCodes.getOrDefault(row.key(), List.of());
                    assertThat(row.statusCodes())
                            .withFailMessage("README row " + row.method() + " " + row.path()
                                    + ": Status codes differ from the @ApiResponse codes of its handler: README "
                                    + row.statusCodes() + ", @ApiResponse " + expected)
                            .isEqualTo(expected);
                }));
    }
}
