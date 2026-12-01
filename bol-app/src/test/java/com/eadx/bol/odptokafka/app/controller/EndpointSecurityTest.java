package com.eadx.bol.odptokafka.app.controller;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.DynamicTest;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.boot.actuate.autoconfigure.availability.AvailabilityProbesAutoConfiguration;
import org.springframework.boot.actuate.autoconfigure.endpoint.EndpointAutoConfiguration;
import org.springframework.boot.actuate.autoconfigure.endpoint.web.WebEndpointAutoConfiguration;
import org.springframework.boot.actuate.autoconfigure.health.HealthContributorAutoConfiguration;
import org.springframework.boot.actuate.autoconfigure.health.HealthEndpointAutoConfiguration;
import org.springframework.boot.actuate.autoconfigure.management.HeapDumpWebEndpointAutoConfiguration;
import org.springframework.boot.actuate.autoconfigure.web.server.ManagementContextAutoConfiguration;
import org.springframework.boot.actuate.autoconfigure.web.servlet.ServletManagementContextAutoConfiguration;
import org.springframework.boot.autoconfigure.ImportAutoConfiguration;
import org.springframework.boot.autoconfigure.availability.ApplicationAvailabilityAutoConfiguration;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpMethod;
import org.springframework.http.MediaType;
import org.springframework.test.context.TestPropertySource;
import org.springframework.web.bind.annotation.RequestMethod;
import org.springframework.web.method.HandlerMethod;
import org.springframework.web.servlet.mvc.method.RequestMappingInfo;
import org.springframework.web.servlet.mvc.method.annotation.RequestMappingHandlerMapping;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.hamcrest.Matchers.startsWith;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.request;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.options;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.header;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

/**
 * L5-03: every endpoint the product maps refuses a request without credentials. The endpoints are
 * read from the handler mapping, not from a hand-kept list, so a new endpoint is tested as soon as
 * it is mapped. Every request carries the marker {@code Content-Type: application/json}, so
 * a write is not refused by the CSRF check first and the 401 comes from authentication; the
 * {@code X-Requested-With} marker is left out of the other tests: the product's
 * {@code BasicAuthEntryPoint} challenges such a request like any other (Spring Security's default
 * entry point would answer it with a bare 401), which {@code anonymousXhrIsRefusedWithABasicChallenge}
 * pins. The actuator endpoints are served
 * in this slice too (the web slice does not load them by itself), with the exposure the product sets
 * in {@code common.properties}. The CORS cases run the product's {@code CorsConfigurationSource}
 * with one listed example origin. The liveness and readiness groups of
 * {@code runtime.properties} are validated here too, so the availability probe indicators are part of the
 * slice.
 */
@ImportAutoConfiguration({EndpointAutoConfiguration.class, WebEndpointAutoConfiguration.class,
        HealthContributorAutoConfiguration.class, HealthEndpointAutoConfiguration.class,
        HeapDumpWebEndpointAutoConfiguration.class, ManagementContextAutoConfiguration.class,
        ServletManagementContextAutoConfiguration.class, ApplicationAvailabilityAutoConfiguration.class,
        AvailabilityProbesAutoConfiguration.class})
@TestPropertySource(properties = "application.cors.allowed-origins=" + EndpointSecurityTest.LISTED_ORIGIN)
class EndpointSecurityTest extends RestSliceTest {

    static final String LISTED_ORIGIN = "https://allowed.example";
    private static final String UNLISTED_ORIGIN = "https://other.example";
    private static final String PRODUCT_PACKAGE = "com.eadx.bol.odptokafka.app";
    private static final Pattern PATH_VARIABLE = Pattern.compile("\\{([^}/]+)}");

    @Autowired
    @Qualifier("requestMappingHandlerMapping")
    private RequestMappingHandlerMapping handlerMapping;

    private record Endpoint(Class<?> controller, HttpMethod method, String pattern) {

        String requestPath() {
            return PATH_VARIABLE.matcher(pattern).replaceAll(variable ->
                    "isMaster".equals(variable.group(1)) ? "true" : SAMPLE);
        }
    }

    private List<Endpoint> productEndpoints() {
        List<Endpoint> endpoints = new ArrayList<>();
        for (Map.Entry<RequestMappingInfo, HandlerMethod> entry : handlerMapping.getHandlerMethods().entrySet()) {
            Class<?> controller = entry.getValue().getBeanType();
            if (!controller.getPackageName().startsWith(PRODUCT_PACKAGE)) {
                continue;
            }
            Set<RequestMethod> methods = entry.getKey().getMethodsCondition().getMethods();
            Set<RequestMethod> sent = methods.isEmpty() ? Set.of(RequestMethod.GET) : methods;
            for (String pattern : entry.getKey().getPatternValues()) {
                for (RequestMethod method : sent) {
                    endpoints.add(new Endpoint(controller, method.asHttpMethod(), pattern));
                }
            }
        }
        endpoints.sort(Comparator.comparing(Endpoint::pattern).thenComparing(e -> e.method().name()));
        return endpoints;
    }

    @TestFactory
    @DisplayName("L5-03 every mapped endpoint refuses a request without credentials")
    Stream<DynamicTest> everyMappedEndpointRefusesARequestWithoutCredentials() {
        return productEndpoints().stream().map(endpoint -> DynamicTest.dynamicTest(
                "L5-03 " + endpoint.method().name() + " " + endpoint.pattern()
                        + " refuses a request without credentials",
                () -> mvc.perform(request(endpoint.method(), endpoint.requestPath())
                                .contentType(MediaType.APPLICATION_JSON))
                        .andExpect(status().isUnauthorized())
                        .andExpect(header().string(HttpHeaders.WWW_AUTHENTICATE, startsWith("Basic")))));
    }

    @Test
    @DisplayName("L5-03 the handler mapping lists endpoints of every controller")
    void theHandlerMappingListsEndpointsOfEveryController() {
        Set<Class<?>> controllers = productEndpoints().stream()
                .map(Endpoint::controller)
                .collect(Collectors.toSet());

        assertThat(controllers).contains(
                MaintenanceController.class, SapViewController.class,
                SapMetadataController.class, FullLoadController.class, RecordController.class, CsvController.class,
                OperationController.class);
    }

    @Test
    @DisplayName("anonymous GET /actuator/heapdump is refused with a Basic challenge")
    void anonymousHeapdumpIsRefusedWithABasicChallenge() throws Exception {
        mvc.perform(get("/actuator/heapdump"))
                .andExpect(status().isUnauthorized())
                .andExpect(header().string(HttpHeaders.WWW_AUTHENTICATE, startsWith("Basic")));
    }

    @Test
    @DisplayName("anonymous GET /api/odp/tables with X-Requested-With: XMLHttpRequest is refused with a Basic challenge")
    void anonymousXhrIsRefusedWithABasicChallenge() throws Exception {
        mvc.perform(get("/api/odp/tables").header("X-Requested-With", "XMLHttpRequest"))
                .andExpect(status().isUnauthorized())
                .andExpect(header().string(HttpHeaders.WWW_AUTHENTICATE, startsWith("Basic")));
    }

    @Test
    @DisplayName("anonymous GET /actuator/health is answered")
    void anonymousHealthIsAnswered() throws Exception {
        mvc.perform(get("/actuator/health"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.status").exists());
    }

    @Test
    @DisplayName("a preflight from a listed origin to /api/** is allowed with credentials")
    void preflightFromAListedOriginIsAllowedWithCredentials() throws Exception {
        mvc.perform(options("/api/odp/views")
                        .header(HttpHeaders.ORIGIN, LISTED_ORIGIN)
                        .header(HttpHeaders.ACCESS_CONTROL_REQUEST_METHOD, "GET"))
                .andExpect(status().isOk())
                .andExpect(header().string(HttpHeaders.ACCESS_CONTROL_ALLOW_ORIGIN, LISTED_ORIGIN))
                .andExpect(header().string(HttpHeaders.ACCESS_CONTROL_ALLOW_CREDENTIALS, "true"));
    }

    @Test
    @DisplayName("a cross-origin request from an unlisted origin to /api/** is refused")
    void crossOriginRequestFromAnUnlistedOriginIsRefused() throws Exception {
        mvc.perform(options("/api/odp/views")
                        .header(HttpHeaders.ORIGIN, UNLISTED_ORIGIN)
                        .header(HttpHeaders.ACCESS_CONTROL_REQUEST_METHOD, "GET"))
                .andExpect(status().isForbidden())
                .andExpect(header().doesNotExist(HttpHeaders.ACCESS_CONTROL_ALLOW_ORIGIN));
    }
}
