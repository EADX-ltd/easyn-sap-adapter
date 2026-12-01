package com.eadx.bol.odptokafka.common.security.basic;

import static org.hamcrest.Matchers.startsWith;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.multipart;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.request;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.content;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.header;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import jakarta.servlet.Filter;
import java.nio.charset.StandardCharsets;
import java.util.Base64;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpMethod;
import org.springframework.mock.web.MockHttpServletRequest;
import org.springframework.mock.web.MockHttpServletResponse;
import org.springframework.security.authentication.BadCredentialsException;
import org.springframework.test.context.TestPropertySource;
import org.springframework.test.context.junit.jupiter.web.SpringJUnitWebConfig;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestMethod;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.context.WebApplicationContext;
import org.springframework.web.servlet.config.annotation.EnableWebMvc;

/**
 * Tests the basic-auth security of {@code BasicWebSecurityConfigurerAdapter} on a probe endpoint: missing or wrong
 * credentials answer the 401 of {@code BasicAuthEntryPoint}, with its realm and body, the read credential only reads, the operator credential changes state when the
 * {@code X-Requested-With} marker rules allow it, and the health probes stay open. A Spring web context driven through
 * MockMvc.
 */
@SpringJUnitWebConfig(classes = {BasicWebSecurityConfigurerAdapter.class, BasicAuthTest.WebConfig.class})
@TestPropertySource(properties = {
        "application.basic.auth.username=probe-user",
        "application.basic.auth.password=probe-pass",
        "application.basic.auth.read.username=probe-reader",
        "application.basic.auth.read.password=probe-read-pass"})
class BasicAuthTest {

    private static final String RIGHT = "probe-user:probe-pass";
    private static final String READER = "probe-reader:probe-read-pass";
    private static final String WRONG = "probe-user:not-the-pass";
    /** The marker a cross-site form cannot set; the value is free. */
    private static final String MARKER = "X-Requested-With";
    private static final String MARKER_VALUE = "XMLHttpRequest";

    @Configuration
    @EnableWebMvc
    static class WebConfig {

        @Bean
        ProbeController probeController() {
            return new ProbeController();
        }
    }

    @RestController
    static class ProbeController {

        @GetMapping({"/api/probe", "/swagger-ui.html", "/v3/api-docs", "/actuator/health", "/internal/x"})
        public String probe() {
            return "ok";
        }

        @RequestMapping(path = "/api/probe",
                method = {RequestMethod.POST, RequestMethod.PUT, RequestMethod.DELETE, RequestMethod.PATCH})
        public String change() {
            return "changed";
        }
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

    private static String basic(String userAndPassword) {
        return "Basic " + Base64.getEncoder().encodeToString(userAndPassword.getBytes(StandardCharsets.UTF_8));
    }

    @Test
    @DisplayName("L1-08 an API request without credentials is refused")
    void withoutCredentials() throws Exception {
        mvc.perform(get("/api/probe")).andExpect(status().isUnauthorized());
    }

    @Test
    @DisplayName("L1-08 an API request with wrong credentials is refused")
    void wrongCredentials() throws Exception {
        mvc.perform(get("/api/probe").header(HttpHeaders.AUTHORIZATION, basic(WRONG)))
                .andExpect(status().isUnauthorized());
    }

    @Test
    @DisplayName("an API request without credentials gets the 401 of BasicAuthEntryPoint")
    void withoutCredentialsEntryPoint() throws Exception {
        mvc.perform(get("/api/probe"))
                .andExpect(status().isUnauthorized())
                .andExpect(header().string("WWW-Authenticate", "Basic realm=\"EADX\""))
                .andExpect(content().string(startsWith("HTTP Status 401 - ")));
    }

    @Test
    @DisplayName("an API request with wrong credentials gets the 401 of BasicAuthEntryPoint")
    void wrongCredentialsEntryPoint() throws Exception {
        mvc.perform(get("/api/probe").header(HttpHeaders.AUTHORIZATION, basic(WRONG)))
                .andExpect(status().isUnauthorized())
                .andExpect(header().string("WWW-Authenticate", "Basic realm=\"EADX\""))
                .andExpect(content().string(startsWith("HTTP Status 401 - ")));
    }

    @Test
    @DisplayName("L1-08 an API request with credentials passes")
    void withCredentials() throws Exception {
        mvc.perform(get("/api/probe").header(HttpHeaders.AUTHORIZATION, basic(RIGHT)))
                .andExpect(status().isOk())
                .andExpect(content().string("ok"));
    }

    @Test
    @DisplayName("L1-08 the read credential reads")
    void readerReads() throws Exception {
        mvc.perform(get("/api/probe").header(HttpHeaders.AUTHORIZATION, basic(READER)))
                .andExpect(status().isOk())
                .andExpect(content().string("ok"));
    }

    @ParameterizedTest(name = "the read credential cannot {0}")
    @ValueSource(strings = {"POST", "PUT", "DELETE", "PATCH"})
    void readerCannotChangeState(String method) throws Exception {
        mvc.perform(request(HttpMethod.valueOf(method), "/api/probe")
                        .header(HttpHeaders.AUTHORIZATION, basic(READER))
                        .header(MARKER, MARKER_VALUE))
                .andExpect(status().isForbidden());
    }

    @Test
    @DisplayName("the operator credential changes state")
    void operatorChangesState() throws Exception {
        mvc.perform(post("/api/probe").header(HttpHeaders.AUTHORIZATION, basic(RIGHT))
                        .header(MARKER, MARKER_VALUE))
                .andExpect(status().isOk())
                .andExpect(content().string("changed"));
    }

    @Test
    @DisplayName("a multipart POST without the header is refused")
    void multipartWithoutMarkerIsRefused() throws Exception {
        mvc.perform(multipart("/api/probe").header(HttpHeaders.AUTHORIZATION, basic(RIGHT)))
                .andExpect(status().isForbidden());
    }

    @Test
    @DisplayName("a JSON POST with charset passes")
    void jsonWithCharsetPasses() throws Exception {
        mvc.perform(post("/api/probe").header(HttpHeaders.AUTHORIZATION, basic(RIGHT))
                        .contentType("application/json;charset=UTF-8"))
                .andExpect(status().isOk())
                .andExpect(content().string("changed"));
    }

    @Test
    @DisplayName("a GET needs no marker")
    void getNeedsNoMarker() throws Exception {
        mvc.perform(get("/api/probe").header(HttpHeaders.AUTHORIZATION, basic(RIGHT)))
                .andExpect(status().isOk())
                .andExpect(content().string("ok"));
    }

    @Test
    @DisplayName("L1-08 the health probes are open")
    void healthIsOpen() throws Exception {
        mvc.perform(get("/actuator/health"))
                .andExpect(status().isOk())
                .andExpect(content().string("ok"));
    }

    @ParameterizedTest(name = "unlisted {0} needs credentials")
    @ValueSource(strings = {"/internal/x", "/swagger-ui.html", "/v3/api-docs"})
    void unlistedPathsNeedCredentials(String path) throws Exception {
        mvc.perform(get(path)).andExpect(status().isUnauthorized());
    }

    @Test
    @DisplayName("L1-08 the entry point answers 401 with the realm")
    void entryPoint() throws Exception {
        BasicAuthEntryPoint entryPoint = new BasicAuthEntryPoint();
        entryPoint.afterPropertiesSet();
        MockHttpServletRequest request = new MockHttpServletRequest("GET", "/api/probe");
        MockHttpServletResponse response = new MockHttpServletResponse();

        entryPoint.commence(request, response, new BadCredentialsException("nope"));

        assertEquals(401, response.getStatus());
        assertEquals("Basic realm=\"EADX\"", response.getHeader("WWW-Authenticate"));
        String body = response.getContentAsString();
        assertTrue(body.startsWith("HTTP Status 401 - nope"), () -> "body was: " + body);
    }
}
