package com.eadx.bol.odptokafka.common.security.basic;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;

import jakarta.servlet.Filter;
import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.Map;
import java.util.stream.Stream;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.NestedExceptionUtils;
import org.springframework.core.env.MapPropertySource;
import org.springframework.http.HttpHeaders;
import org.springframework.mock.web.MockServletContext;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.context.support.AnnotationConfigWebApplicationContext;
import org.springframework.web.servlet.config.annotation.EnableWebMvc;

/**
 * Proves that the basic-auth security configuration refuses to start with a blank (empty or whitespace-only)
 * username or password of the operator pair or of the read pair, and that the start-up error names the property and its environment variable without
 * carrying the password's value. Each row starts its own web application context with the credentials placed in a
 * property source as they are, so a whitespace-only value reaches the configuration unchanged; if the context starts
 * anyway, the row fails with the status a request with those credentials receives.
 */
class BasicAuthCredentialsTest {

    private static final String USERNAME_PROPERTY = "application.basic.auth.username";
    private static final String PASSWORD_PROPERTY = "application.basic.auth.password";
    private static final String USERNAME_VARIABLE = "BOL_BASIC_AUTH_USERNAME";
    private static final String PASSWORD_VARIABLE = "BOL_BASIC_AUTH_PASSWORD";
    private static final String READ_USERNAME_PROPERTY = "application.basic.auth.read.username";
    private static final String READ_PASSWORD_PROPERTY = "application.basic.auth.read.password";
    private static final String READ_USERNAME_VARIABLE = "BOL_BASIC_AUTH_READ_USERNAME";
    private static final String READ_PASSWORD_VARIABLE = "BOL_BASIC_AUTH_READ_PASSWORD";
    private static final String SET_PASSWORD = "probe-pass";
    private static final String READER = "probe-reader";
    private static final String READER_PASSWORD = "probe-read-pass";

    @Configuration
    @EnableWebMvc
    static class ProbeWebConfig {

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

    static Stream<Arguments> blankCredentials() {
        return Stream.of(
                Arguments.of("empty password stops start-up",
                        "probe-user", "", READER, READER_PASSWORD, PASSWORD_VARIABLE, PASSWORD_PROPERTY),
                Arguments.of("whitespace-only password stops start-up",
                        "probe-user", " \t ", READER, READER_PASSWORD, PASSWORD_VARIABLE, PASSWORD_PROPERTY),
                Arguments.of("empty username stops start-up",
                        "", SET_PASSWORD, READER, READER_PASSWORD, USERNAME_VARIABLE, USERNAME_PROPERTY),
                Arguments.of("whitespace-only username stops start-up",
                        "   ", SET_PASSWORD, READER, READER_PASSWORD, USERNAME_VARIABLE, USERNAME_PROPERTY),
                Arguments.of("empty read password stops start-up",
                        "probe-user", SET_PASSWORD, READER, "", READ_PASSWORD_VARIABLE, READ_PASSWORD_PROPERTY),
                Arguments.of("whitespace-only read username stops start-up",
                        "probe-user", SET_PASSWORD, "  ", READER_PASSWORD, READ_USERNAME_VARIABLE,
                        READ_USERNAME_PROPERTY));
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("blankCredentials")
    void blankCredentialStopsStartUp(String label, String username, String password, String readUsername,
            String readPassword, String variable, String property) throws Exception {
        Throwable cause = startUpFailure(username, password, readUsername, readPassword);

        assertInstanceOf(IllegalStateException.class, cause,
                label + ": start-up should fail with an IllegalStateException naming " + variable);
        String message = cause.getMessage();
        assertTrue(message != null && message.contains(variable),
                label + ": the start-up error should name " + variable);
        assertTrue(message.contains(property),
                label + ": the start-up error should name " + property);
        if (USERNAME_VARIABLE.equals(variable) || READ_PASSWORD_VARIABLE.equals(variable)) {
            assertFalse(message.contains(SET_PASSWORD),
                    label + ": the start-up error should not carry the password's value");
        }
        if (READ_USERNAME_VARIABLE.equals(variable)) {
            assertFalse(message.contains(READER_PASSWORD),
                    label + ": the start-up error should not carry the read password's value");
        }
    }

    private static Throwable startUpFailure(String username, String password, String readUsername,
            String readPassword) throws Exception {
        AnnotationConfigWebApplicationContext ctx = new AnnotationConfigWebApplicationContext();
        ctx.setServletContext(new MockServletContext());
        ctx.register(BasicWebSecurityConfigurerAdapter.class, ProbeWebConfig.class);
        ctx.getEnvironment().getPropertySources().addFirst(new MapPropertySource("credentials",
                Map.of(USERNAME_PROPERTY, username, PASSWORD_PROPERTY, password,
                        READ_USERNAME_PROPERTY, readUsername, READ_PASSWORD_PROPERTY, readPassword)));
        try {
            ctx.refresh();
        } catch (RuntimeException e) {
            return NestedExceptionUtils.getMostSpecificCause(e);
        }
        try (ctx) {
            MockMvc mvc = MockMvcBuilders.webAppContextSetup(ctx)
                    .addFilters(ctx.getBean("springSecurityFilterChain", Filter.class))
                    .build();
            int status = mvc.perform(get("/api/probe").header(HttpHeaders.AUTHORIZATION, basic(username, password)))
                    .andReturn().getResponse().getStatus();
            return fail("start-up succeeded with a blank credential; GET /api/probe with it answered " + status);
        }
    }

    private static String basic(String username, String password) {
        String pair = username + ":" + password;
        return "Basic " + Base64.getEncoder().encodeToString(pair.getBytes(StandardCharsets.UTF_8));
    }
}
