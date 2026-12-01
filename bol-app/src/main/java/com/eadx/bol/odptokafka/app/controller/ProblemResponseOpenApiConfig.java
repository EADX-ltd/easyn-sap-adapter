package com.eadx.bol.odptokafka.app.controller;

import io.swagger.v3.oas.models.Components;
import io.swagger.v3.oas.models.OpenAPI;
import io.swagger.v3.oas.models.Operation;
import io.swagger.v3.oas.models.PathItem;
import io.swagger.v3.oas.models.media.Content;
import io.swagger.v3.oas.models.media.IntegerSchema;
import io.swagger.v3.oas.models.media.MediaType;
import io.swagger.v3.oas.models.media.ObjectSchema;
import io.swagger.v3.oas.models.media.Schema;
import io.swagger.v3.oas.models.media.StringSchema;
import io.swagger.v3.oas.models.responses.ApiResponse;
import io.swagger.v3.oas.models.responses.ApiResponses;
import org.springdoc.core.customizers.GlobalOpenApiCustomizer;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.util.Map;

/**
 * Describes in the OpenAPI document the error body every route answers: the RFC 9457 problem
 * {@code ControllerExceptionHandler} writes, as the schema {@value #PROBLEM_SCHEMA}.
 *
 * <p>Every error response (code 400 or more) of every operation gets the content {@code application/problem+json}
 * referencing that schema, in place of what springdoc derived from the handler's return type, and every operation
 * lists 406, which the framework answers for an {@code Accept} header naming no media type the route can produce.
 */
@Configuration(proxyBeanMethods = false)
public class ProblemResponseOpenApiConfig {

    /** The name of the problem schema under {@code components.schemas}. */
    static final String PROBLEM_SCHEMA = "ProblemDetail";

    private static final String PROBLEM_REF = "#/components/schemas/" + PROBLEM_SCHEMA;
    private static final String PROBLEM_JSON = "application/problem+json";
    private static final String NOT_ACCEPTABLE = "406";
    private static final int FIRST_ERROR_CODE = 400;

    /**
     * Registers the problem schema, adds 406 to each operation and points each error response at the schema.
     *
     * @return the customizer springdoc applies to the default document and to every group
     */
    @Bean
    GlobalOpenApiCustomizer problemResponseCustomizer() {
        return openApi -> {
            registerSchema(openApi);
            if (openApi.getPaths() == null) {
                return;
            }
            for (PathItem pathItem : openApi.getPaths().values()) {
                for (Operation operation : pathItem.readOperations()) {
                    describeErrors(operation);
                }
            }
        };
    }

    private static void registerSchema(OpenAPI openApi) {
        if (openApi.getComponents() == null) {
            openApi.setComponents(new Components());
        }
        openApi.getComponents().addSchemas(PROBLEM_SCHEMA, new ObjectSchema()
                .description("RFC 9457 problem: the body of every error answer")
                .addProperty("type", new StringSchema().format("uri")
                        .description("URI identifying the problem type; about:blank when none is given"))
                .addProperty("title", new StringSchema().description("Short summary of the status"))
                .addProperty("status", new IntegerSchema().description("The HTTP status code"))
                .addProperty("detail", new StringSchema().description("What went wrong for this request"))
                .addProperty("instance", new StringSchema().format("uri").description("The request path"))
                .addProperty("message", new StringSchema().description("Equal to detail"))
                .addProperty("parameter", new StringSchema()
                        .description("The request parameter or part at fault, for a parameter or part error")));
    }

    private static void describeErrors(Operation operation) {
        if (operation.getResponses() == null) {
            operation.setResponses(new ApiResponses());
        }
        ApiResponses responses = operation.getResponses();
        if (!responses.containsKey(NOT_ACCEPTABLE)) {
            responses.addApiResponse(NOT_ACCEPTABLE, new ApiResponse().description(
                    "The `Accept` header names no media type this route can produce, `application/xml` for example"));
        }
        for (Map.Entry<String, ApiResponse> response : responses.entrySet()) {
            if (isError(response.getKey())) {
                response.getValue().setContent(new Content().addMediaType(PROBLEM_JSON,
                        new MediaType().schema(new Schema<>().$ref(PROBLEM_REF))));
            }
        }
    }

    private static boolean isError(String code) {
        return code.matches("\\d{3}") && Integer.parseInt(code) >= FIRST_ERROR_CODE;
    }
}
