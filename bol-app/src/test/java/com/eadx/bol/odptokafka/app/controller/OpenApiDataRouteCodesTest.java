package com.eadx.bol.odptokafka.app.controller;

import org.junit.jupiter.api.DynamicTest;
import org.junit.jupiter.api.TestFactory;

import java.util.stream.Stream;

/**
 * Each operation of the data controllers (full loads, operations, record counts, CSV)
 * declares in the OpenAPI document exactly the statuses its handler and {@code ControllerExceptionHandler} can
 * answer, as {@link HandlerStatusTable} lists them; no code more, no code less.
 */
class OpenApiDataRouteCodesTest extends OpenApiDocumentSliceTest {

    @TestFactory
    Stream<DynamicTest> dataRouteCodes() throws Exception {
        return declaresExactly(HandlerStatusTable.rowsOf(HandlerStatusTable.DATA_TAGS), operations(document()))
                .stream();
    }
}
