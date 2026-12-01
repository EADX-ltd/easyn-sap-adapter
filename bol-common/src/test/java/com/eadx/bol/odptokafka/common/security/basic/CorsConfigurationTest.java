package com.eadx.bol.odptokafka.common.security.basic;

import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.options;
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
import org.springframework.test.context.TestPropertySource;
import org.springframework.test.context.junit.jupiter.web.SpringJUnitWebConfig;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.context.WebApplicationContext;
import org.springframework.web.servlet.config.annotation.EnableWebMvc;

/**
 * Tests the CORS rules of {@code BasicWebSecurityConfigurerAdapter}: an allowed origin gets its origin back with
 * credentials allowed, its preflight is answered before authentication, and any other origin gets no allow-origin
 * header. A Spring web context with a probe controller, driven through MockMvc; {@code CorsDefaultOriginsTest} reuses
 * its {@code WebConfig}.
 */
@SpringJUnitWebConfig(classes = {BasicWebSecurityConfigurerAdapter.class, CorsConfigurationTest.WebConfig.class})
@TestPropertySource(properties = {
        "application.basic.auth.username=probe-user",
        "application.basic.auth.password=probe-pass",
        "application.basic.auth.read.username=probe-reader",
        "application.basic.auth.read.password=probe-read-pass",
        "application.cors.allowed-origins=https://allowed.example, https://second.example"})
class CorsConfigurationTest {

    static final String CREDENTIALS = "probe-user:probe-pass";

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

        @GetMapping("/api/probe")
        public String probe() {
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

    static MockMvc mockMvc(WebApplicationContext ctx) {
        return MockMvcBuilders.webAppContextSetup(ctx)
                .addFilters(ctx.getBean("springSecurityFilterChain", Filter.class))
                .build();
    }

    static String basic(String userAndPassword) {
        return "Basic " + Base64.getEncoder().encodeToString(userAndPassword.getBytes(StandardCharsets.UTF_8));
    }

    @Test
    @DisplayName("a request from an allowed origin gets its origin back with credentials allowed")
    void allowedOrigin() throws Exception {
        mvc.perform(get("/api/probe")
                        .header(HttpHeaders.ORIGIN, "https://allowed.example")
                        .header(HttpHeaders.AUTHORIZATION, basic(CREDENTIALS)))
                .andExpect(status().isOk())
                .andExpect(header().string(HttpHeaders.ACCESS_CONTROL_ALLOW_ORIGIN, "https://allowed.example"))
                .andExpect(header().string(HttpHeaders.ACCESS_CONTROL_ALLOW_CREDENTIALS, "true"));
    }

    @Test
    @DisplayName("a preflight from an allowed origin is answered before authentication")
    void preflightFromAllowedOrigin() throws Exception {
        mvc.perform(options("/api/probe")
                        .header(HttpHeaders.ORIGIN, "https://second.example")
                        .header(HttpHeaders.ACCESS_CONTROL_REQUEST_METHOD, "GET"))
                .andExpect(status().isOk())
                .andExpect(header().string(HttpHeaders.ACCESS_CONTROL_ALLOW_ORIGIN, "https://second.example"));
    }

    @Test
    @DisplayName("a request from an origin that is not allowed gets no allow-origin header")
    void originNotAllowed() throws Exception {
        mvc.perform(get("/api/probe")
                        .header(HttpHeaders.ORIGIN, "https://other.example")
                        .header(HttpHeaders.AUTHORIZATION, basic(CREDENTIALS)))
                .andExpect(status().isForbidden())
                .andExpect(header().doesNotExist(HttpHeaders.ACCESS_CONTROL_ALLOW_ORIGIN));
    }
}
