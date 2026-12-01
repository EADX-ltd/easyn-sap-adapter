package com.eadx.bol.odptokafka.common.security.basic;

import io.swagger.v3.oas.models.Operation;
import io.swagger.v3.oas.models.PathItem;
import io.swagger.v3.oas.models.media.StringSchema;
import io.swagger.v3.oas.models.parameters.HeaderParameter;
import io.swagger.v3.oas.models.parameters.Parameter;
import java.util.Map;
import java.util.Set;
import org.springdoc.core.customizers.GlobalOpenApiCustomizer;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/**
 * Declares the CSRF marker header of {@link BasicWebSecurityConfigurerAdapter} in the OpenAPI document, so
 * Swagger UI sends it on every state-changing call.
 *
 * <p>Every POST, PUT, DELETE and PATCH operation of every document (the default one and each group) gains a
 * required header parameter {@value BasicWebSecurityConfigurerAdapter#MARKER_HEADER} whose schema default is
 * {@value #MARKER_VALUE}; Swagger UI prefills it in "Try it out". Read operations stay as they are.
 */
@Configuration
public class CsrfMarkerOpenApiConfig {

    /** The value Swagger UI prefills for the marker header. */
    public static final String MARKER_VALUE = "XMLHttpRequest";

    private static final Set<PathItem.HttpMethod> STATE_CHANGING = Set.of(
            PathItem.HttpMethod.POST, PathItem.HttpMethod.PUT, PathItem.HttpMethod.DELETE, PathItem.HttpMethod.PATCH);

    /**
     * Adds the marker header parameter to each state-changing operation of the document.
     *
     * @return the customizer springdoc applies to the default document and to every group
     */
    @Bean
    public GlobalOpenApiCustomizer csrfMarkerHeaderCustomizer() {
        return openApi -> {
            if (openApi.getPaths() == null) {
                return;
            }
            for (PathItem pathItem : openApi.getPaths().values()) {
                for (Map.Entry<PathItem.HttpMethod, Operation> entry : pathItem.readOperationsMap().entrySet()) {
                    if (STATE_CHANGING.contains(entry.getKey())) {
                        addMarker(entry.getValue());
                    }
                }
            }
        };
    }

    private static void addMarker(Operation operation) {
        if (operation.getParameters() != null) {
            for (Parameter parameter : operation.getParameters()) {
                if (BasicWebSecurityConfigurerAdapter.MARKER_HEADER.equalsIgnoreCase(parameter.getName())
                        && "header".equals(parameter.getIn())) {
                    return;
                }
            }
        }
        operation.addParametersItem(new HeaderParameter()
                .name(BasicWebSecurityConfigurerAdapter.MARKER_HEADER)
                .required(true)
                .description("CSRF marker: a state-changing request without it (or without a JSON Content-Type)"
                        + " is refused with 403")
                .schema(new StringSchema()._default(MARKER_VALUE)));
    }
}
