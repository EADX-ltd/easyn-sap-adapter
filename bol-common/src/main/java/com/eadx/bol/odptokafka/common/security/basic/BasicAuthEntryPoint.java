package com.eadx.bol.odptokafka.common.security.basic;


import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import org.springframework.security.core.AuthenticationException;
import org.springframework.security.web.authentication.www.BasicAuthenticationEntryPoint;
import org.springframework.stereotype.Component;

import java.io.IOException;
import java.io.PrintWriter;

/**
 * A basic-authentication entry point for the realm {@code EADX}: an unauthenticated request gets status 401, a
 * {@code WWW-Authenticate: Basic} challenge and a plain-text body {@code HTTP Status 401 - <reason>}, where the
 * reason is the message of the authentication failure. Imported as a bean by {@code BasicWebSecurityConfigurerAdapter},
 * whose filter chain uses it as the {@code httpBasic} entry point, so every refused call gets this answer.
 */
@Component
public class BasicAuthEntryPoint extends BasicAuthenticationEntryPoint {

    @Override
    public void commence(
            HttpServletRequest request, HttpServletResponse response, AuthenticationException authEx)
            throws IOException {
        response.addHeader("WWW-Authenticate", "Basic realm=\"" + getRealmName() + "\"");
        response.setStatus(HttpServletResponse.SC_UNAUTHORIZED);
        PrintWriter writer = response.getWriter();
        writer.println("HTTP Status 401 - " + authEx.getMessage());
    }

    @Override
    public void afterPropertiesSet() {
        setRealmName("EADX");
        super.afterPropertiesSet();
    }
}
