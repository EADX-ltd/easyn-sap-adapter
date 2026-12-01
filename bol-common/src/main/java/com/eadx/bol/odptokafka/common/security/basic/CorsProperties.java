package com.eadx.bol.odptokafka.common.security.basic;

import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * The cross-origin setting of {@link BasicWebSecurityConfigurerAdapter}, under the prefix {@code application.cors}.
 *
 * @param allowedOrigins the comma-separated origins allowed on {@code /api/**}; empty allows no cross-origin access
 */
@ConfigurationProperties("application.cors")
public record CorsProperties(String allowedOrigins) {
}
