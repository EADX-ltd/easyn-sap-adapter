package com.eadx.bol.odptokafka.common.security.basic;

import static org.junit.jupiter.api.Assertions.assertNull;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.cookie;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.header;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import jakarta.servlet.Filter;
import java.nio.charset.StandardCharsets;
import java.util.Base64;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.http.HttpHeaders;
import org.springframework.http.MediaType;
import org.springframework.test.context.TestPropertySource;
import org.springframework.test.context.junit.jupiter.web.SpringJUnitWebConfig;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.MvcResult;
import org.springframework.test.web.servlet.ResultActions;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.context.WebApplicationContext;
import org.springframework.web.servlet.config.annotation.EnableWebMvc;

/**
 * Tests that the filter chain of {@code BasicWebSecurityConfigurerAdapter} keeps no HTTP session: an authenticated
 * GET, an authenticated POST with the marker, a refused anonymous GET and a forgeable POST the CSRF rule refuses
 * under {@code /api/**} leave no session and set no {@code JSESSIONID} cookie. A Spring web context with a probe controller, driven through MockMvc.
 */
@SpringJUnitWebConfig(classes = {BasicWebSecurityConfigurerAdapter.class, BasicAuthStatelessTest.ProbeConfig.class})
@TestPropertySource(properties = {
        "application.basic.auth.username=probe-user",
        "application.basic.auth.password=probe-pass",
        "application.basic.auth.read.username=probe-reader",
        "application.basic.auth.read.password=probe-read-pass"})
class BasicAuthStatelessTest {

    private static final String OPERATOR = "probe-user:probe-pass";
    /** The marker a cross-site form cannot set; the value is free. */
    private static final String MARKER = "X-Requested-With";
    private static final String MARKER_VALUE = "XMLHttpRequest";

    @Configuration
    @EnableWebMvc
    static class ProbeConfig {

        @Bean
        ProbeController probeController() {
            return new ProbeController();
        }
    }

    @RestController
    static class ProbeController {

        @GetMapping("/api/probe")
        public String probe() {
            return "ok";
        }

        @PostMapping("/api/probe")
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

    private static void assertNoSession(ResultActions actions, String call) throws Exception {
        MvcResult result = actions
                .andExpect(cookie().doesNotExist("JSESSIONID"))
                .andExpect(header().doesNotExist("Set-Cookie"))
                .andReturn();
        assertNull(result.getRequest().getSession(false), "session after " + call);
    }

    @Test
    @DisplayName("an authenticated GET under /api creates no session")
    void operatorGetCreatesNoSession() throws Exception {
        ResultActions actions = mvc.perform(get("/api/probe").header(HttpHeaders.AUTHORIZATION, basic(OPERATOR)))
                .andExpect(status().isOk());
        assertNoSession(actions, "GET /api/probe with the operator credential");
    }

    @Test
    @DisplayName("an authenticated POST with the marker under /api creates no session")
    void operatorPostWithMarkerCreatesNoSession() throws Exception {
        ResultActions actions = mvc.perform(post("/api/probe")
                        .header(HttpHeaders.AUTHORIZATION, basic(OPERATOR))
                        .header(MARKER, MARKER_VALUE))
                .andExpect(status().isOk());
        assertNoSession(actions, "POST /api/probe with the operator credential and the marker");
    }

    @Test
    @DisplayName("a refused anonymous GET under /api creates no session")
    void anonymousGetCreatesNoSession() throws Exception {
        ResultActions actions = mvc.perform(get("/api/probe"))
                .andExpect(status().isUnauthorized());
        assertNoSession(actions, "GET /api/probe without credentials");
    }

    @Test
    @DisplayName("a forgeable POST under /api is refused with 403 and creates no session")
    void forgeablePostIsRefusedWithoutSession() throws Exception {
        ResultActions actions = mvc.perform(post("/api/probe")
                        .header(HttpHeaders.AUTHORIZATION, basic(OPERATOR))
                        .contentType(MediaType.APPLICATION_FORM_URLENCODED))
                .andExpect(status().isForbidden());
        assertNoSession(actions, "POST /api/probe without marker");
    }
}
