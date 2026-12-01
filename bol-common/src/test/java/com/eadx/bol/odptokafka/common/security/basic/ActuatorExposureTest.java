package com.eadx.bol.odptokafka.common.security.basic;

import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import jakarta.servlet.Filter;
import java.nio.charset.StandardCharsets;
import java.util.Base64;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.SpringBootConfiguration;
import org.springframework.boot.actuate.autoconfigure.availability.AvailabilityProbesAutoConfiguration;
import org.springframework.boot.actuate.autoconfigure.endpoint.EndpointAutoConfiguration;
import org.springframework.boot.actuate.autoconfigure.endpoint.web.WebEndpointAutoConfiguration;
import org.springframework.boot.actuate.autoconfigure.env.EnvironmentEndpointAutoConfiguration;
import org.springframework.boot.actuate.autoconfigure.health.HealthContributorAutoConfiguration;
import org.springframework.boot.actuate.autoconfigure.health.HealthEndpointAutoConfiguration;
import org.springframework.boot.actuate.autoconfigure.info.InfoEndpointAutoConfiguration;
import org.springframework.boot.actuate.autoconfigure.logging.LoggersEndpointAutoConfiguration;
import org.springframework.boot.actuate.autoconfigure.management.HeapDumpWebEndpointAutoConfiguration;
import org.springframework.boot.actuate.autoconfigure.metrics.CompositeMeterRegistryAutoConfiguration;
import org.springframework.boot.actuate.autoconfigure.metrics.MetricsAutoConfiguration;
import org.springframework.boot.actuate.autoconfigure.metrics.export.prometheus.PrometheusMetricsExportAutoConfiguration;
import org.springframework.boot.actuate.autoconfigure.web.server.ManagementContextAutoConfiguration;
import org.springframework.boot.actuate.autoconfigure.web.servlet.ServletManagementContextAutoConfiguration;
import org.springframework.boot.autoconfigure.ImportAutoConfiguration;
import org.springframework.boot.autoconfigure.availability.ApplicationAvailabilityAutoConfiguration;
import org.springframework.boot.autoconfigure.context.PropertyPlaceholderAutoConfiguration;
import org.springframework.boot.autoconfigure.http.HttpMessageConvertersAutoConfiguration;
import org.springframework.boot.autoconfigure.jackson.JacksonAutoConfiguration;
import org.springframework.boot.autoconfigure.web.servlet.DispatcherServletAutoConfiguration;
import org.springframework.boot.autoconfigure.web.servlet.WebMvcAutoConfiguration;
import org.springframework.boot.logging.LoggerConfiguration;
import org.springframework.boot.logging.LoggingSystem;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.http.HttpHeaders;
import org.springframework.http.MediaType;
import org.springframework.test.context.TestPropertySource;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;
import org.springframework.web.context.WebApplicationContext;

/**
 * Tests which actuator endpoints an anonymous caller reaches: health answers 200, the other exposed paths 401, the heap
 * dump is not served and a loggers POST changes no level; with credentials the exposed paths answer 200. A Spring Boot
 * mock web context over {@code common.properties}, driven through MockMvc.
 */
@SpringBootTest(classes = ActuatorExposureTest.App.class, webEnvironment = SpringBootTest.WebEnvironment.MOCK)
@TestPropertySource(locations = "classpath:common.properties", properties = {
        "application.basic.auth.username=probe-user",
        "application.basic.auth.password=probe-pass",
        "application.basic.auth.read.username=probe-reader",
        "application.basic.auth.read.password=probe-read-pass",
        "management.endpoint.health.probes.enabled=true"})
class ActuatorExposureTest {

    private static final String PROBE_LOGGER = "bol.actuator.probe";
    private static final String PROBE_CREDENTIALS = "probe-user:probe-pass";

    @SpringBootConfiguration
    @Import(BasicWebSecurityConfigurerAdapter.class)
    @ImportAutoConfiguration({
            PropertyPlaceholderAutoConfiguration.class,
            JacksonAutoConfiguration.class,
            HttpMessageConvertersAutoConfiguration.class,
            DispatcherServletAutoConfiguration.class,
            WebMvcAutoConfiguration.class,
            ApplicationAvailabilityAutoConfiguration.class,
            EndpointAutoConfiguration.class,
            WebEndpointAutoConfiguration.class,
            ManagementContextAutoConfiguration.class,
            ServletManagementContextAutoConfiguration.class,
            HealthContributorAutoConfiguration.class,
            HealthEndpointAutoConfiguration.class,
            AvailabilityProbesAutoConfiguration.class,
            InfoEndpointAutoConfiguration.class,
            LoggersEndpointAutoConfiguration.class,
            HeapDumpWebEndpointAutoConfiguration.class,
            EnvironmentEndpointAutoConfiguration.class,
            MetricsAutoConfiguration.class,
            CompositeMeterRegistryAutoConfiguration.class,
            PrometheusMetricsExportAutoConfiguration.class})
    static class App {
    }

    @Autowired
    private WebApplicationContext ctx;

    private MockMvc mvc;

    @BeforeEach
    void setUp() {
        mvc = MockMvcBuilders.webAppContextSetup(ctx)
                .addFilters(ctx.getBean("springSecurityFilterChain", Filter.class))
                .build();
    }

    @AfterEach
    void resetProbeLogger() {
        LoggingSystem.get(getClass().getClassLoader()).setLogLevel(PROBE_LOGGER, null);
    }

    @Test
    @DisplayName("an anonymous heap dump is not served")
    void anonymousHeapDumpIsNotServed() throws Exception {
        int status = mvc.perform(get("/actuator/heapdump")).andReturn().getResponse().getStatus();

        assertTrue(status == 401 || status == 404, "expected 401 or 404 but was " + status);
    }

    @Test
    @DisplayName("an anonymous loggers POST changes no log level")
    void anonymousLoggersPostChangesNoLevel() throws Exception {
        mvc.perform(post("/actuator/loggers/" + PROBE_LOGGER)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"configuredLevel\":\"DEBUG\"}"))
                .andExpect(status().is4xxClientError());

        LoggerConfiguration configuration =
                LoggingSystem.get(getClass().getClassLoader()).getLoggerConfiguration(PROBE_LOGGER);
        if (configuration != null) {
            assertNull(configuration.getConfiguredLevel());
        }
    }

    @ParameterizedTest(name = "anonymous health {0} answers 200")
    @ValueSource(strings = {"/actuator/health", "/actuator/health/liveness"})
    void anonymousHealthAnswersOk(String path) throws Exception {
        mvc.perform(get(path)).andExpect(status().isOk());
    }

    @ParameterizedTest(name = "anonymous {0} answers 401")
    @ValueSource(strings = {"/actuator", "/actuator/info", "/actuator/prometheus", "/actuator/env"})
    void anonymousActuatorPathAnswersUnauthorized(String path) throws Exception {
        mvc.perform(get(path)).andExpect(status().isUnauthorized());
    }

    @ParameterizedTest(name = "{0} with credentials answers 200")
    @ValueSource(strings = {"/actuator/info", "/actuator/prometheus"})
    void authenticatedActuatorPathAnswersOk(String path) throws Exception {
        mvc.perform(get(path).header(HttpHeaders.AUTHORIZATION, basic(PROBE_CREDENTIALS)))
                .andExpect(status().isOk());
    }

    private static String basic(String userAndPassword) {
        return "Basic " + Base64.getEncoder().encodeToString(userAndPassword.getBytes(StandardCharsets.UTF_8));
    }
}
