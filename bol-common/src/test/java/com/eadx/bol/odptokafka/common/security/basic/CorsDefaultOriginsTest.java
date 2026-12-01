package com.eadx.bol.odptokafka.common.security.basic;

import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.header;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.HttpHeaders;
import org.springframework.test.context.TestPropertySource;
import org.springframework.test.context.junit.jupiter.web.SpringJUnitWebConfig;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.web.context.WebApplicationContext;

/**
 * Tests that with no allowed origins configured a cross-origin request gets no allow-origin header. The Spring web
 * context of {@code CorsConfigurationTest} over {@code common.properties}, driven through MockMvc.
 */
@SpringJUnitWebConfig(classes = {BasicWebSecurityConfigurerAdapter.class, CorsConfigurationTest.WebConfig.class})
@TestPropertySource(locations = "classpath:common.properties", properties = {
        "application.basic.auth.username=probe-user",
        "application.basic.auth.password=probe-pass",
        "application.basic.auth.read.username=probe-reader",
        "application.basic.auth.read.password=probe-read-pass"})
class CorsDefaultOriginsTest {

    @Autowired
    private WebApplicationContext ctx;

    private MockMvc mvc;

    @BeforeEach
    void setUp() {
        mvc = CorsConfigurationTest.mockMvc(ctx);
    }

    @Test
    @DisplayName("with no origins configured a cross-origin request gets no allow-origin header")
    void noOriginsConfigured() throws Exception {
        mvc.perform(get("/api/probe")
                        .header(HttpHeaders.ORIGIN, "https://allowed.example")
                        .header(HttpHeaders.AUTHORIZATION, CorsConfigurationTest.basic(CorsConfigurationTest.CREDENTIALS)))
                .andExpect(status().isForbidden())
                .andExpect(header().doesNotExist(HttpHeaders.ACCESS_CONTROL_ALLOW_ORIGIN));
    }
}
