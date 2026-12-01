package com.eadx.bol.odptokafka.app.controller;

import com.eadx.bol.odptokafka.adapter.odp.OdpConnector;
import com.eadx.bol.odptokafka.adapter.odp.TableType;
import com.eadx.bol.odptokafka.adapter.odp.ViewListing;
import com.eadx.bol.odptokafka.adapter.table.TableCatalog;
import com.eadx.bol.odptokafka.app.controller.response.ViewCreationResponse;
import com.eadx.bol.odptokafka.app.controller.response.ViewListResponse;
import com.eadx.bol.odptokafka.app.controller.response.ViewResponse;
import com.eadx.bol.odptokafka.app.operation.OperationStatus;
import com.eadx.bol.odptokafka.app.operation.TableOutcome;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.responses.ApiResponse;
import io.swagger.v3.oas.annotations.tags.Tag;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.lang3.exception.ExceptionUtils;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.util.ArrayList;
import java.util.List;

import static com.eadx.bol.odptokafka.app.utils.TableUtils.s4TableNames;

/**
 * The SAP views resource: lists the ODP views in SAP, reads the view of a table and creates the view of one
 * table or, as a bulk operation, of every S/4 table. Every endpoint calls SAP through the {@link OdpConnector}.
 */
@RestController
@Tag(name = "SAP views", description = "Lists, reads and creates the SAP views of the tables.")
@RequestMapping(path = "api/odp")
@RequiredArgsConstructor
@Slf4j
@org.springframework.boot.autoconfigure.condition.ConditionalOnProperty(name = "odp.services.enabled", havingValue = "true")
public class SapViewController {

    private final OdpConnector odpConnector;
    private final OperationExecutor operationExecutor;
    private final TableCatalog catalog;

    /**
     * Reads from SAP the name and description of the ODP view of every table of the catalog, one RFC call
     * ({@code ZGET_CDS_VIEW}) per table; a table SAP knows no view for is left out.
     * <p>
     * Effect: calls SAP over RFC (JCo) once per table and only reads; no Kafka send.
     * <p>
     * Every table's call is made; a failing call does not end the request. A table whose call fails is listed in
     * {@code failures} with its {@code tableName}, a {@code kind} and a {@code message}: {@code SAP_ERROR} when SAP
     * answers the call with an error ({@code BolUpstreamErrorException}), {@code SAP_UNREACHABLE} while the SAP
     * connection is down ({@code BolRuntimeConditionException} or {@code BolUpstreamUnavailableException}),
     * {@code MISSING_FUNCTION_MODULE} when SAP lacks the function module {@code ZGET_CDS_VIEW}, {@code OTHER} for
     * any other exception. The message is the exception's own message for the first three kinds and the fixed
     * {@code Unexpected error} for {@code OTHER}; for {@code MISSING_FUNCTION_MODULE} this
     * differs from {@code ControllerExceptionHandler}, which answers {@code Unexpected error}.
     * <p>
     * Status: 200 while at least one table answered, and when the catalog is empty. When every table
     * failed, the first failure (in the order of the table list) is answered by {@code ControllerExceptionHandler}
     * as on any other route: 502 for a SAP error, 503 while SAP cannot be reached, 500 for a missing function
     * module, a SAP connection that is not open yet, or any other exception.
     *
     * @return 200 with {@code views}, the views of the tables that answered (empty when SAP knows none), and
     *         {@code failures}, one entry per table whose call failed (empty when none failed)
     */
    @Operation(summary = "List the SAP views",
            description = "Reads the names and descriptions of the ODP views from SAP; synchronous, one SAP "
                    + "call per table; failing tables are listed with their errors.")
    @ApiResponse(responseCode = "200",
            description = "The views of the tables that answered and the failures of the others")
    @ApiResponse(responseCode = "500",
            description = "Every table failed with a missing function module or an unexpected error")
    @ApiResponse(responseCode = "502", description = "Every table failed: SAP answered the first call with an error")
    @ApiResponse(responseCode = "503", description = "Every table failed: SAP cannot be reached")
    @GetMapping(path = "/views", produces = MediaType.APPLICATION_JSON_VALUE)
    public ResponseEntity<ViewListResponse> getAllViews() {
        ViewListing listing = odpConnector.listViews();
        if (listing.everyTableFailed()) {
            throw listing.failures().get(0).error();
        }
        return ResponseEntity.ok(ViewListResponse.from(listing));
    }

    /**
     * Reads from SAP the name and description of the table's ODP view, one RFC call ({@code ZGET_CDS_VIEW}).
     * <p>
     * Effect: calls SAP over RFC (JCo) once and only reads; no Kafka send.
     * <p>
     * Failure, answered by {@code ControllerExceptionHandler}: 400 for a blank {@code tableName}, 502 when SAP
     * answers the call with an error ({@code BolUpstreamErrorException}), 503 while the SAP connection is down and
     * being retried ({@code BolRuntimeConditionException}), 500 when SAP lacks the function module
     * {@code ZGET_CDS_VIEW}, when the SAP connection is not open yet, and for any other exception.
     *
     * @param tableName the table whose view is read; it need not be a configured table
     * @return 200 with the table's views, empty when SAP knows none
     */
    @Operation(summary = "Read the SAP view of a table",
            description = "Reads the name and description of the table's ODP view from SAP; synchronous, one "
                    + "SAP call.")
    @ApiResponse(responseCode = "200", description = "The table's view")
    @ApiResponse(responseCode = "400", description = "The table name is blank")
    @ApiResponse(responseCode = "500",
            description = "SAP lacks the function module ZGET_CDS_VIEW, the SAP connection is not open yet, or an "
                    + "unexpected error; the cause is logged")
    @ApiResponse(responseCode = "502", description = "SAP answered the call with an error")
    @ApiResponse(responseCode = "503", description = "SAP cannot be reached")
    @GetMapping(path = "/tables/{tableName}/view", produces = MediaType.APPLICATION_JSON_VALUE)
    public ResponseEntity<List<ViewResponse>> getView(@PathVariable @NotBlank String tableName) {
        return ResponseEntity.ok(odpConnector.getViewNameAndDescription(tableName).stream().map(ViewResponse::from).toList());
    }

    /**
     * Creates the SAP view of the table, as master data when {@code master} is {@code true}, as transactional data
     * when {@code false}, and by the table's configured type when absent (a table not configured as master data is
     * created as transactional).
     * <p>
     * Effect: calls SAP over RFC (JCo) once, function module {@code ZCREATE_CDS}, which creates or updates the CDS
     * view in SAP; no Kafka send.
     * <p>
     * Failure, answered by {@code ControllerExceptionHandler}: 400 for a blank {@code tableName} or a {@code master}
     * that is not a boolean, 502 when SAP answers the call with an error ({@code BolUpstreamErrorException}), 503
     * while the SAP connection is down and being retried ({@code BolRuntimeConditionException}), 500 when SAP
     * answers a message that is neither created, updated nor unchanged, when SAP lacks
     * the function module {@code ZCREATE_CDS}, when the SAP connection is not open yet, and for any other exception.
     *
     * @param tableName the table whose view is created
     * @param master    {@code true} for a master-data view, {@code false} for a transactional one; absent,
     *                  the connector picks by the table's type
     * @return 200 with the created view
     */
    @Operation(summary = "Create the SAP view of a table",
            description = "Creates the table's ODP view in SAP, as master data when master is true, as "
                    + "transactional data when false, and by the table's type when absent; synchronous, one "
                    + "SAP call.")
    @ApiResponse(responseCode = "200", description = "The created view")
    @ApiResponse(responseCode = "400", description = "The table name is blank, or master is not a boolean")
    @ApiResponse(responseCode = "500",
            description = "SAP answered an unrecognised message, SAP lacks the function module ZCREATE_CDS, the "
                    + "SAP connection is not open yet, or an unexpected error; the cause is logged")
    @ApiResponse(responseCode = "502", description = "SAP answered the call with an error")
    @ApiResponse(responseCode = "503", description = "SAP cannot be reached")
    @PostMapping(path = "/tables/{tableName}/view", produces = MediaType.APPLICATION_JSON_VALUE)
    public ResponseEntity<ViewCreationResponse> createView(@PathVariable @NotBlank String tableName,
                                                           @RequestParam(name = "master", required = false) Boolean master) {
        if (master == null) {
            return ResponseEntity.ok(ViewCreationResponse.from(odpConnector.createView(tableName)));
        }
        TableType tableType = master ? TableType.MASTER_DATA : TableType.TRANSACTIONAL;
        return ResponseEntity.ok(ViewCreationResponse.from(odpConnector.createView(tableName, tableType)));
    }

    /**
     * Deprecated alias of {@link #createView(String, Boolean)} without {@code master}: the view's type follows the
     * table's configured type.
     * <p>
     * Effect: one RFC call (JCo) to SAP, {@code ZCREATE_CDS}, that creates or updates the view; no Kafka send.
     * <p>
     * Failure, answered by {@code ControllerExceptionHandler}: 400 for a blank {@code tableName}, 502 when SAP
     * answers with an error, 503 while the SAP connection is down and being retried, 500 for an unrecognised SAP
     * message, a missing function module, a SAP connection not open yet and any other exception.
     *
     * @param tableName the table whose view is created
     * @return the answer of {@link #createView(String, Boolean)}
     */
    @DeprecatedRoute
    @Operation(summary = "Create the SAP view of a table (deprecated)",
            description = "Deprecated alias of POST /api/odp/tables/{tableName}/view without master; "
                    + "synchronous, one SAP call.")
    @ApiResponse(responseCode = "200", description = "The created view")
    @ApiResponse(responseCode = "400", description = "The table name is blank")
    @ApiResponse(responseCode = "500",
            description = "SAP answered an unrecognised message, SAP lacks the function module ZCREATE_CDS, the "
                    + "SAP connection is not open yet, or an unexpected error; the cause is logged")
    @ApiResponse(responseCode = "502", description = "SAP answered the call with an error")
    @ApiResponse(responseCode = "503", description = "SAP cannot be reached")
    @PostMapping(path = "/views/{tableName}", produces = MediaType.APPLICATION_JSON_VALUE)
    public ResponseEntity<ViewCreationResponse> createViewAlias(@PathVariable @NotBlank String tableName) {
        return createView(tableName, null);
    }

    /**
     * Deprecated alias of {@link #createView(String, Boolean)}, with the {@code master} flag in the path.
     * <p>
     * Effect: one RFC call (JCo) to SAP, {@code ZCREATE_CDS}, that creates or updates the view; no Kafka send.
     * <p>
     * Failure, answered by {@code ControllerExceptionHandler}: 400 for a blank {@code tableName} or an
     * {@code isMaster} that is not a boolean, 502 when SAP answers with an error, 503 while the SAP connection is
     * down and being retried, 500 for an unrecognised SAP message, a missing function module, a SAP connection not
     * open yet and any other exception.
     *
     * @param tableName the table whose view is created
     * @param isMaster  the {@code master} flag
     * @return the answer of {@link #createView(String, Boolean)}
     */
    @DeprecatedRoute
    @Operation(summary = "Create the SAP view of a table with its type (deprecated)",
            description = "Deprecated alias of POST /api/odp/tables/{tableName}/view?master={isMaster}; "
                    + "synchronous, one SAP call.")
    @ApiResponse(responseCode = "200", description = "The created view")
    @ApiResponse(responseCode = "400", description = "The table name is blank, or isMaster is not a boolean")
    @ApiResponse(responseCode = "500",
            description = "SAP answered an unrecognised message, SAP lacks the function module ZCREATE_CDS, the "
                    + "SAP connection is not open yet, or an unexpected error; the cause is logged")
    @ApiResponse(responseCode = "502", description = "SAP answered the call with an error")
    @ApiResponse(responseCode = "503", description = "SAP cannot be reached")
    @PostMapping(path = "/views/{tableName}/{isMaster}", produces = MediaType.APPLICATION_JSON_VALUE)
    public ResponseEntity<ViewCreationResponse> createViewAlias(@PathVariable @NotBlank String tableName, @PathVariable @NotNull Boolean isMaster) {
        return createView(tableName, isMaster);
    }

    /**
     * Deprecated alias of {@link #createView(String, Boolean)}, with {@code tableName} and {@code isMaster} as query
     * parameters.
     * <p>
     * Effect: one RFC call (JCo) to SAP, {@code ZCREATE_CDS}, that creates or updates the view; no Kafka send.
     * <p>
     * Failure, answered by {@code ControllerExceptionHandler}: 400 for a missing or blank {@code tableName}, a
     * missing {@code isMaster} or one that is not a boolean, 502 when SAP answers with an error, 503 while the SAP
     * connection is down and being retried, 500 for an unrecognised SAP message, a missing function module, a SAP
     * connection not open yet and any other exception.
     *
     * @param tableName the table whose view is created
     * @param isMaster  the {@code master} flag
     * @return the answer of {@link #createView(String, Boolean)}
     */
    @DeprecatedRoute
    @Operation(summary = "Create the SAP view of a table, parameters in the query (deprecated)",
            description = "Deprecated alias of POST /api/odp/tables/{tableName}/view?master={isMaster}, with "
                    + "tableName and isMaster as query parameters; synchronous, one SAP call.")
    @ApiResponse(responseCode = "200", description = "The created view")
    @ApiResponse(responseCode = "400", description = "tableName or isMaster missing, or isMaster not a boolean")
    @ApiResponse(responseCode = "500",
            description = "SAP answered an unrecognised message, SAP lacks the function module ZCREATE_CDS, the "
                    + "SAP connection is not open yet, or an unexpected error; the cause is logged")
    @ApiResponse(responseCode = "502", description = "SAP answered the call with an error")
    @ApiResponse(responseCode = "503", description = "SAP cannot be reached")
    @PostMapping(path = "/views/createAlt", produces = MediaType.APPLICATION_JSON_VALUE)
    public ResponseEntity<ViewCreationResponse> createViewAlt(@RequestParam @NotBlank String tableName,
                                                              @RequestParam @NotNull Boolean isMaster) {
        return createView(tableName, isMaster);
    }

    /**
     * Creates the SAP view of every S/4 table on the operation pool.
     * <p>
     * Effect: in the background, one RFC call (JCo) to SAP per listed table, {@code ZCREATE_CDS}, which creates or
     * updates the table's view, by the table's configured type; no Kafka send.
     * <p>
     * Failure, answered by {@code ControllerExceptionHandler}: the method refuses synchronously with 409 while a
     * creation of all views is queued or running and with 503 when the operation queue is full (both a
     * {@code BolHttpException} with its own status), and answers 500 for any other exception. A failure of the
     * background run (a failed view is recorded and the next one is created) is reported in the operation record,
     * read through {@code GET /api/odp/operations/{id}}, not as an HTTP status.
     *
     * @return 202 with the status of the accepted run and its status URL as {@code Location}; the run's
     * status lists every listed table with its outcome in {@code tables} and ends DONE with
     * {@code "<created> of <total> views created"} when every view was created, FAILED with a cause naming
     * each failed view with its failure and the count created otherwise; 409 while a creation of all views
     * is queued or running
     */
    @Operation(summary = "Create the SAP view of every table",
            description = "Creates the SAP view of every listed S/4 table in the background, one after the other, "
                    + "one SAP call per table; answers 202 with the status URL. A failed view is recorded and the "
                    + "next one is created. Poll GET /api/odp/operations/{id}.")
    @ApiResponse(responseCode = "202", description = "Run accepted; body and Location name its status")
    @ApiResponse(responseCode = "409", description = "A creation of all views is already queued or running")
    @ApiResponse(responseCode = "500",
            description = "Unexpected error: any failure no other status covers; the cause is logged")
    @ApiResponse(responseCode = "503", description = "The operation queue is full")
    @PostMapping(path = "/views", produces = MediaType.APPLICATION_JSON_VALUE)
    public ResponseEntity<OperationStatus> createAllViews() {
        return OperationController.accepted(operationExecutor.submitTables("create-all-views", this::createViewsOfAllTables));
    }

    /**
     * Creates the view of every listed table; every table is tried even after a failure, and each failed
     * view is logged with its failure.
     *
     * @return one outcome per listed table, a failed view with SAP's message as its reason, and the summary
     *     {@code "<created> of <total> views created"} or, when any view failed,
     *     {@code "View creation failed for <k> of <total> views (<created> created): <table> (<reason>); ..."}
     */
    private OperationResult createViewsOfAllTables() {
        List<String> tableNames = s4TableNames(catalog.all());
        List<TableOutcome> outcomes = new ArrayList<>();
        List<String> failures = new ArrayList<>();
        for (String name : tableNames) {
            log.info("Creating view for {}", name);
            try {
                odpConnector.createView(name);
                outcomes.add(TableOutcome.done(name));
            } catch (RuntimeException e) {
                String reason = ExceptionUtils.getMessage(e);
                log.error("View creation of table {} failed", name, e);
                TableOutcome failed = TableOutcome.failed(name, reason);
                outcomes.add(failed);
                failures.add(failed.summaryLine());
            }
        }
        int created = tableNames.size() - failures.size();
        String summary = failures.isEmpty()
                ? created + " of " + tableNames.size() + " views created"
                : "View creation failed for " + failures.size() + " of " + tableNames.size() + " views (" + created
                        + " created): " + String.join("; ", failures);
        return new OperationResult(summary, outcomes);
    }
}
