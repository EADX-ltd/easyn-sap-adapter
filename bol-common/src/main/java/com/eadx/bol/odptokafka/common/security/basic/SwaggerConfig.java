package com.eadx.bol.odptokafka.common.security.basic;

import io.swagger.v3.oas.models.Components;
import io.swagger.v3.oas.models.OpenAPI;
import io.swagger.v3.oas.models.info.Info;
import io.swagger.v3.oas.models.security.SecurityScheme;
import org.springdoc.core.models.GroupedOpenApi;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/**
 * The OpenAPI description springdoc serves for the REST API, imported through {@code BasicAuthRestConfig}.
 */
@Configuration
public class SwaggerConfig {

    /**
     * The document header (title, version {@code 1.0}, description) and an HTTP basic security scheme named
     * {@code basicAuth}. The scheme is declared, not applied: an operation shows it only where the operation itself
     * references {@code basicAuth}.
     *
     * @return the OpenAPI model springdoc starts from
     */
    @Bean
    public OpenAPI customOpenAPI() {
        return new OpenAPI()
                .info(new Info().title("BOL REST API")
                        .version("1.0")
                        .description("Documentation of BOL API endpoints"))
                .components(new Components()
                        .addSecuritySchemes("basicAuth", new SecurityScheme()
                                .type(SecurityScheme.Type.HTTP)
                                .scheme("basic")));
    }

    /**
     * The API group {@code public}, holding every endpoint under {@code /api/**}; endpoints outside that path do not
     * appear in this group's document.
     *
     * @return the group definition
     */
    @Bean
    public GroupedOpenApi publicApi() {
        return GroupedOpenApi.builder()
                .group("public")
                .pathsToMatch("/api/**")
                .build();
    }
}