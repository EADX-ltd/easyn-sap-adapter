package com.eadx.bol.odptokafka.common.security.basic;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import jakarta.servlet.Filter;
import java.nio.charset.StandardCharsets;
import java.util.Base64;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springdoc.core.configuration.SpringDocConfiguration;
import org.springdoc.core.configuration.SpringDocUIConfiguration;
import org.springdoc.core.properties.SpringDocConfigProperties;
import org.springdoc.core.properties.SwaggerUiConfigParameters;
import org.springdoc.core.properties.SwaggerUiConfigProperties;
import org.springdoc.core.properties.SwaggerUiOAuthProperties;
import org.springdoc.webmvc.core.configuration.MultipleOpenApiSupportConfiguration;
import org.springdoc.webmvc.core.configuration.SpringDocWebMvcConfiguration;
import org.springdoc.webmvc.ui.SwaggerConfig;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.SpringBootConfiguration;
import org.springframework.boot.actuate.autoconfigure.endpoint.EndpointAutoConfiguration;
import org.springframework.boot.actuate.autoconfigure.endpoint.web.WebEndpointAutoConfiguration;
import org.springframework.boot.actuate.autoconfigure.health.HealthContributorAutoConfiguration;
import org.springframework.boot.actuate.autoconfigure.health.HealthEndpointAutoConfiguration;
import org.springframework.boot.actuate.autoconfigure.web.server.ManagementContextAutoConfiguration;
import org.springframework.boot.actuate.autoconfigure.web.servlet.ServletManagementContextAutoConfiguration;
import org.springframework.boot.autoconfigure.ImportAutoConfiguration;
import org.springframework.boot.autoconfigure.context.PropertyPlaceholderAutoConfiguration;
import org.springframework.boot.autoconfigure.http.HttpMessageConvertersAutoConfiguration;
import org.springframework.boot.autoconfigure.web.ServerProperties;
import org.springframework.boot.autoconfigure.jackson.JacksonAutoConfiguration;
import org.springframework.boot.autoconfigure.web.servlet.DispatcherServletAutoConfiguration;
import org.springframework.boot.autoconfigure.web.servlet.WebMvcAutoConfiguration;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.http.HttpHeaders;
import org.springframework.test.context.TestPropertySource;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PatchMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.context.WebApplicationContext;

/**
 * Swagger UI and the OpenAPI document of springdoc sit behind the login of the security filter chain, and
 * springdoc's own {@code enabled} keys switch them off.
 */
@SpringBootTest(classes = SpringDocExposureTest.App.class, webEnvironment = SpringBootTest.WebEnvironment.MOCK)
@TestPropertySource(locations = "classpath:common.properties", properties = {
        "application.basic.auth.username=probe-user",
        "application.basic.auth.password=probe-pass",
        "application.basic.auth.read.username=probe-reader",
        "application.basic.auth.read.password=probe-read-pass"})
class SpringDocExposureTest {

    private static final String PROBE_CREDENTIALS = "probe-user:probe-pass";

    @SpringBootConfiguration
    @Import({BasicWebSecurityConfigurerAdapter.class, CsrfMarkerOpenApiConfig.class, ProbeController.class})
    @EnableConfigurationProperties(ServerProperties.class)
    @ImportAutoConfiguration({
            PropertyPlaceholderAutoConfiguration.class,
            JacksonAutoConfiguration.class,
            HttpMessageConvertersAutoConfiguration.class,
            DispatcherServletAutoConfiguration.class,
            WebMvcAutoConfiguration.class,
            EndpointAutoConfiguration.class,
            WebEndpointAutoConfiguration.class,
            ManagementContextAutoConfiguration.class,
            ServletManagementContextAutoConfiguration.class,
            HealthContributorAutoConfiguration.class,
            HealthEndpointAutoConfiguration.class,
            SpringDocConfiguration.class,
            SpringDocConfigProperties.class,
            SpringDocWebMvcConfiguration.class,
            MultipleOpenApiSupportConfiguration.class,
            SwaggerConfig.class,
            SwaggerUiConfigProperties.class,
            SwaggerUiConfigParameters.class,
            SwaggerUiOAuthProperties.class,
            SpringDocUIConfiguration.class})
    static class App {
    }

    @RestController
    static class ProbeController {
        @GetMapping("/api/probe")
        String read() {
            return "ok";
        }

        @PostMapping("/api/probe")
        String create() {
            return "ok";
        }

        @PutMapping("/api/probe")
        String replace() {
            return "ok";
        }

        @DeleteMapping("/api/probe")
        String delete() {
            return "ok";
        }

        @PatchMapping("/api/probe")
        String change() {
            return "ok";
        }
    }

    @Autowired
    private WebApplicationContext ctx;

    private MockMvc mvc;

    @BeforeEach
    void setUp() {
        mvc = mockMvc(ctx);
    }

    @ParameterizedTest(name = "the API description needs credentials: {0}")
    @ValueSource(strings = {"/swagger-ui.html", "/swagger-ui/index.html", "/api-docs"})
    void apiDescriptionNeedsCredentials(String path) throws Exception {
        mvc.perform(get(path)).andExpect(status().isUnauthorized());
    }

    @Test
    @DisplayName("the API description is served after login")
    void apiDescriptionIsServedAfterLogin() throws Exception {
        mvc.perform(get("/swagger-ui/index.html").header(HttpHeaders.AUTHORIZATION, basic(PROBE_CREDENTIALS)))
                .andExpect(status().isOk());
        mvc.perform(get("/api-docs").header(HttpHeaders.AUTHORIZATION, basic(PROBE_CREDENTIALS)))
                .andExpect(status().isOk());
        int entry = mvc.perform(get("/swagger-ui.html").header(HttpHeaders.AUTHORIZATION, basic(PROBE_CREDENTIALS)))
                .andReturn().getResponse().getStatus();
        assertTrue(entry >= 200 && entry < 400, "expected 2xx or 3xx for /swagger-ui.html but was " + entry);
    }

    @Test
    @DisplayName("the API description declares the marker header on state-changing operations")
    void apiDescriptionDeclaresMarkerHeader() throws Exception {
        String document = mvc.perform(get("/api-docs").header(HttpHeaders.AUTHORIZATION, basic(PROBE_CREDENTIALS)))
                .andExpect(status().isOk())
                .andReturn().getResponse().getContentAsString();
        JsonNode probe = new ObjectMapper().readTree(document).path("paths").path("/api/probe");
        for (String method : new String[] {"post", "put", "delete", "patch"}) {
            JsonNode marker = markerParameter(probe.path(method));
            assertNotNull(marker, "no parameter named X-Requested-With on paths./api/probe." + method);
            assertEquals("header", marker.path("in").asText(), method + " marker location");
            assertTrue(marker.path("required").asBoolean(), method + " marker is required");
            assertEquals("XMLHttpRequest", marker.path("schema").path("default").asText(), method + " marker default");
        }
        assertFalse(probe.path("get").isMissingNode(), "the document lists GET /api/probe");
        assertEquals(null, markerParameter(probe.path("get")), "GET /api/probe declares no marker");
    }

    private static JsonNode markerParameter(JsonNode operation) {
        for (JsonNode parameter : operation.path("parameters")) {
            if ("X-Requested-With".equals(parameter.path("name").asText())) {
                return parameter;
            }
        }
        return null;
    }

    @Nested
    @TestPropertySource(properties = {
            "springdoc.api-docs.enabled=false",
            "springdoc.swagger-ui.enabled=false"})
    class SwitchedOff {

        @Autowired
        private WebApplicationContext switchedOffCtx;

        @ParameterizedTest(name = "the switched-off API description answers 404: {0}")
        @ValueSource(strings = {"/swagger-ui.html", "/swagger-ui/index.html", "/api-docs"})
        void switchedOffApiDescriptionAnswersNotFound(String path) throws Exception {
            mockMvc(switchedOffCtx).perform(get(path).header(HttpHeaders.AUTHORIZATION, basic(PROBE_CREDENTIALS)))
                    .andExpect(status().isNotFound());
        }
    }

    private static MockMvc mockMvc(WebApplicationContext context) {
        return MockMvcBuilders.webAppContextSetup(context)
                .addFilters(context.getBean("springSecurityFilterChain", Filter.class))
                .build();
    }

    private static String basic(String userAndPassword) {
        return "Basic " + Base64.getEncoder().encodeToString(userAndPassword.getBytes(StandardCharsets.UTF_8));
    }
}
