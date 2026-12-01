package com.eadx.bol.odptokafka.common.configuration;

import com.eadx.bol.odptokafka.common.configuration.rest.RestConfiguration;
import com.eadx.bol.odptokafka.common.security.basic.BasicAuthEntryPoint;
import com.eadx.bol.odptokafka.common.security.basic.BasicWebSecurityConfigurerAdapter;
import com.eadx.bol.odptokafka.common.security.basic.CsrfMarkerOpenApiConfig;
import com.eadx.bol.odptokafka.common.security.basic.SwaggerConfig;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Import;

/**
 * REST configuration with basic authentication, imported by an application that serves the REST API. It imports the
 * REST configuration and every component of the {@code security.basic} package by name instead of scanning it.
 */
@Configuration
@Import({RestConfiguration.class, BasicAuthEntryPoint.class, BasicWebSecurityConfigurerAdapter.class,
        CsrfMarkerOpenApiConfig.class, SwaggerConfig.class})
public class BasicAuthRestConfig {
}
