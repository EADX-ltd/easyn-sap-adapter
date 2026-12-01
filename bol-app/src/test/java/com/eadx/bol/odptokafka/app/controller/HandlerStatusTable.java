package com.eadx.bol.odptokafka.app.controller;

import java.util.List;
import java.util.Set;

/**
 * Per operation of the OpenAPI document, the resource group it is tagged with and the exact set of statuses
 * its handler and {@code ControllerExceptionHandler} can answer. Written from the exception to status map of
 * {@code ControllerExceptionHandler} ({@code BolHttpException} its own status, the store-unavailable error 503,
 * {@code BolRuntimeException} 500, {@code RecordNotFoundException} 404, {@code TableLockedException} 409,
 * {@code BolUpstreamUnavailableException} 503, {@code BolUpstreamErrorException} 502,
 * {@code BolValidationException} 400, {@code BolRuntimeConditionException} 503, {@code MultipartException} 400,
 * {@code ConstraintViolationException} 400, any other exception 500, framework request errors 400, 406 and 413)
 * and from the traces of the handlers; never from the annotations. Every operation answers 406 for an
 * unacceptable {@code Accept} header and 500 for an unexpected error. 401 is answered by the security chain of
 * bol-common before any handler runs and is not listed; neither are 404 for an unmapped path, 405 and 415.
 */
final class HandlerStatusTable {

    static final String RECORDS = "Records";
    static final String FULL_LOADS = "Full loads";
    static final String CSV = "CSV";
    static final String MAINTENANCE = "Maintenance";
    static final String SAP_VIEWS = "SAP views";
    static final String SAP_METADATA = "SAP metadata";
    static final String OPERATIONS = "Operations";

    /** The seven resource groups, one per controller. */
    static final Set<String> TAGS = Set.of(RECORDS, FULL_LOADS, CSV, MAINTENANCE, SAP_VIEWS, SAP_METADATA,
            OPERATIONS);

    /** The groups of the data controllers: full loads, operations, records, CSV. */
    static final Set<String> DATA_TAGS = Set.of(FULL_LOADS, OPERATIONS, RECORDS, CSV);

    /** The groups of the SAP-facing controllers: maintenance, SAP metadata, SAP views. */
    static final Set<String> SAP_TAGS = Set.of(MAINTENANCE, SAP_METADATA, SAP_VIEWS);

    /** One operation: method and path as springdoc renders them, its tag and its codes. */
    record Row(String operation, String tag, Set<Integer> codes) {
    }

    static final List<Row> ROWS = List.of(
            // full loads; a blank id answers 400 through method validation of @NotBlank
            new Row("POST /api/odp/tables/{tableName}/full-loads", FULL_LOADS, Set.of(202, 400, 406, 409, 500, 503)),
            new Row("PUT /api/odp/views/{tableName}/fullLoad", FULL_LOADS, Set.of(202, 400, 406, 409, 500, 503)),
            new Row("GET /api/odp/full-loads/{id}", FULL_LOADS, Set.of(200, 400, 404, 406, 500)),
            new Row("GET /api/odp/fullLoads/{id}", FULL_LOADS, Set.of(200, 400, 404, 406, 500)),
            // operations
            new Row("GET /api/odp/operations/{id}", OPERATIONS, Set.of(200, 400, 404, 406, 500)),
            // records
            new Row("GET /api/odp/views/{tableName}/recordCount", RECORDS, Set.of(200, 400, 406, 500, 502, 503)),
            new Row("GET /api/odp/tables/{tableName}/record-count", RECORDS, Set.of(200, 400, 406, 500, 502, 503)),
            // CSV import
            new Row("POST /api/odp/tables/{tableName}/records", CSV, Set.of(200, 400, 406, 413, 500, 503)),
            new Row("POST /api/odp/views/{tableName}/importCsv", CSV, Set.of(200, 400, 406, 413, 500, 503)),
            // maintenance; 409 on the single-table reset: the table lock through loadGate.runIfFree
            new Row("POST /api/odp/tables/{tableName}/resets", MAINTENANCE, Set.of(200, 400, 406, 409, 500, 502, 503)),
            new Row("POST /api/odp/views/{tableName}/reset", MAINTENANCE, Set.of(200, 400, 406, 409, 500, 502, 503)),
            new Row("POST /api/odp/tables/resets", MAINTENANCE, Set.of(202, 406, 409, 500, 503)),
            new Row("POST /api/odp/views/resetAll", MAINTENANCE, Set.of(202, 406, 409, 500, 503)),
            new Row("POST /api/odp/maintenance/views/{name}/reset", MAINTENANCE,
                    Set.of(200, 400, 406, 409, 500, 502, 503)),
            // SAP metadata; GET /api/odp/tables is one operation for the handlers with and without search
            new Row("GET /api/odp/tables", SAP_METADATA, Set.of(200, 406, 500, 502, 503)),
            new Row("GET /api/odp/tables/{searchString}", SAP_METADATA, Set.of(200, 406, 500, 502, 503)),
            new Row("GET /api/odp/tables/{tableName}/xsd", SAP_METADATA, Set.of(200, 400, 406, 500, 502, 503)),
            // a blank viewName answers 400 through @NotBlank; an empty XSD from SAP answers 500
            new Row("GET /api/odp/views/{viewName}/xsd", SAP_METADATA, Set.of(200, 400, 404, 406, 500, 502, 503)),
            new Row("GET /api/odp/views/xsd", SAP_METADATA, Set.of(200, 406, 500, 502, 503)),
            // SAP views; 400 for a blank tableName
            new Row("GET /api/odp/views", SAP_VIEWS, Set.of(200, 406, 500, 502, 503)),
            new Row("GET /api/odp/tables/{tableName}/view", SAP_VIEWS, Set.of(200, 400, 406, 500, 502, 503)),
            new Row("POST /api/odp/tables/{tableName}/view", SAP_VIEWS, Set.of(200, 400, 406, 500, 502, 503)),
            new Row("POST /api/odp/views/{tableName}", SAP_VIEWS, Set.of(200, 400, 406, 500, 502, 503)),
            new Row("POST /api/odp/views/{tableName}/{isMaster}", SAP_VIEWS, Set.of(200, 400, 406, 500, 502, 503)),
            new Row("POST /api/odp/views/createAlt", SAP_VIEWS, Set.of(200, 400, 406, 500, 502, 503)),
            new Row("POST /api/odp/views", SAP_VIEWS, Set.of(202, 406, 409, 500, 503)));

    private HandlerStatusTable() {
    }

    /** The rows whose tag is one of the given groups, in table order. */
    static List<Row> rowsOf(Set<String> tags) {
        return ROWS.stream().filter(row -> tags.contains(row.tag())).toList();
    }
}
