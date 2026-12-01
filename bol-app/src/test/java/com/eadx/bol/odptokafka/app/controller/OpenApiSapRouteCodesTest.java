package com.eadx.bol.odptokafka.app.controller;

import com.fasterxml.jackson.databind.JsonNode;
import org.junit.jupiter.api.DynamicTest;
import org.junit.jupiter.api.TestFactory;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Each operation of the SAP-facing controllers (maintenance, SAP metadata, SAP views) declares in the OpenAPI
 * document exactly the statuses its handler and {@code ControllerExceptionHandler} can answer, as
 * {@link HandlerStatusTable} lists them. The XSD route of a view lists 500: SAP can return an empty XSD, which
 * {@code OdpViewXsdImpl} raises as a {@code BolRuntimeException}, answered with 500.
 */
class OpenApiSapRouteCodesTest extends OpenApiDocumentSliceTest {

    private static final String VIEW_XSD = "GET /api/odp/views/{viewName}/xsd";

    @TestFactory
    Stream<DynamicTest> sapRouteCodes() throws Exception {
        Map<String, JsonNode> operations = operations(document());
        List<DynamicTest> tests = new ArrayList<>(
                declaresExactly(HandlerStatusTable.rowsOf(HandlerStatusTable.SAP_TAGS), operations));
        tests.add(DynamicTest.dynamicTest("OpenAPI responses " + VIEW_XSD + " lists 500", () -> {
            assertThat(operations.get(VIEW_XSD)).as(VIEW_XSD + " is in the document").isNotNull();
            assertThat(codes(operations.get(VIEW_XSD))).as(VIEW_XSD + " does not list 500").contains(500);
        }));
        return tests.stream();
    }
}
