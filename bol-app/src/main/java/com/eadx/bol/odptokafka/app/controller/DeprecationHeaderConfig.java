package com.eadx.bol.odptokafka.app.controller;

import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import org.springframework.context.annotation.Configuration;
import org.springframework.web.method.HandlerMethod;
import org.springframework.web.servlet.HandlerInterceptor;
import org.springframework.web.servlet.config.annotation.InterceptorRegistry;
import org.springframework.web.servlet.config.annotation.WebMvcConfigurer;

import java.time.Instant;

/**
 * Adds the {@code Deprecation} header of RFC 9745 to every answer of a handler method annotated
 * {@link DeprecatedRoute}: {@code @<epoch seconds>} of the day the old routes were deprecated.
 */
@Configuration(proxyBeanMethods = false)
public class DeprecationHeaderConfig implements WebMvcConfigurer {

    /** The name of the header. */
    static final String DEPRECATION = "Deprecation";

    /** The day the old routes were deprecated, 2026-11-23 UTC. */
    static final Instant DEPRECATED_SINCE = Instant.parse("2026-11-23T00:00:00Z");

    /**
     * Registers the interceptor that sets the header.
     *
     * @param registry the interceptor registry of Spring MVC
     */
    @Override
    public void addInterceptors(InterceptorRegistry registry) {
        registry.addInterceptor(new DeprecationHeaderInterceptor());
    }

    /** Sets the header before the handler runs, so error and streamed answers carry it as well. */
    static final class DeprecationHeaderInterceptor implements HandlerInterceptor {

        private static final String VALUE = "@" + DEPRECATED_SINCE.getEpochSecond();

        @Override
        public boolean preHandle(HttpServletRequest request, HttpServletResponse response, Object handler) {
            if (handler instanceof HandlerMethod method && method.hasMethodAnnotation(DeprecatedRoute.class)) {
                response.setHeader(DEPRECATION, VALUE);
            }
            return true;
        }
    }
}
