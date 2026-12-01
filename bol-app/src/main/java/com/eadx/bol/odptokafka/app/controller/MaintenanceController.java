package com.eadx.bol.odptokafka.app.controller;

import com.eadx.bol.odptokafka.adapter.service.base.OdpService;
import com.eadx.bol.odptokafka.adapter.service.base.TableLockedException;
import com.eadx.bol.odptokafka.adapter.table.TableCatalog;
import com.eadx.bol.odptokafka.app.operation.OperationStatus;
import com.eadx.bol.odptokafka.app.operation.TableOutcome;
import com.eadx.bol.odptokafka.app.service.MaintenanceOdpService;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.responses.ApiResponse;
import io.swagger.v3.oas.annotations.tags.Tag;
import jakarta.validation.constraints.NotBlank;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.lang3.exception.ExceptionUtils;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.ArrayList;
import java.util.List;

/**
 * The maintenance resource: the delta resets of one table, of every table on the operation pool, and the
 * maintenance reset under {@code /maintenance}. Every single-table reset goes through the table service's locked
 * reset entry point.
 */
@RestController
@Tag(name = "Maintenance", description = "Resets the delta subscription of one table or of every table.")
@RequestMapping(path = "api/odp")
@RequiredArgsConstructor
@Slf4j
@org.springframework.boot.autoconfigure.condition.ConditionalOnProperty(name = "odp.services.enabled", havingValue = "true")
public class MaintenanceController {

    /** The role's tables: each table's service, looked up by any spelling of its name. */
    private final TableCatalog tables;
    private final OperationExecutor operationExecutor;
    private final MaintenanceOdpService maintenanceOdpService;

    /**
     * Resets the table's delta subscription.
     * <p>
     * Effect: calls SAP over RFC (JCo) once to reset the table's ODP delta subscription, under the table lock taken
     * without waiting; no Kafka send.
     * <p>
     * Failure, answered by {@code ControllerExceptionHandler}: 400 for an unknown table ({@code BolHttpException}
     * from the table lookup, before any SAP call) or a blank name (method validation), 409 while a load of the
     * table holds its lock ({@code TableLockedException}), 502 when SAP answers the RFC with an error or an error
     * row in {@code ET_RETURN} ({@code BolUpstreamErrorException}), 503 while the SAP connection is known to be
     * down ({@code BolRuntimeConditionException}), 500 for any other exception (for example the SAP connection not
     * yet open, a {@code BolRuntimeException}).
     *
     * @param tableName the table whose delta is reset
     * @return 200 once the delta is reset
     */
    @Operation(summary = "Reset a table's delta subscription",
            description = "Resets the table's ODP delta subscription in SAP, so the next delta load starts from a "
                    + "new initialisation. Synchronous, one SAP call; refused with 409 "
                    + "while a load holds the table.")
    @ApiResponse(responseCode = "200", description = "The delta subscription is reset")
    @ApiResponse(responseCode = "400", description = "The table name is blank or unknown")
    @ApiResponse(responseCode = "409", description = "A load of the table holds its lock")
    @ApiResponse(responseCode = "500",
            description = "Unexpected error, for example the SAP connection is not open yet; the cause is logged")
    @ApiResponse(responseCode = "502", description = "SAP answered the call with an error")
    @ApiResponse(responseCode = "503", description = "SAP cannot be reached")
    @PostMapping("/tables/{tableName}/resets")
    public ResponseEntity<Void> resetDelta(@PathVariable @NotBlank String tableName) {
        OdpService<?, ?, ?> odpService = TableLookup.service(tables, tableName);
        log.info("Found ODP service for table {}", odpService.getTableName());
        odpService.resetDelta();
        return ResponseEntity.ok().build();
    }

    /**
     * Deprecated alias of {@link #resetDelta(String)}.
     * <p>
     * Effect: one RFC call (JCo) that resets the table's ODP delta subscription in SAP, under the table lock; no
     * Kafka send.
     * <p>
     * Failure, answered by {@code ControllerExceptionHandler}: 400 for an unknown table or a blank name, 409 while a
     * load of the table holds its lock, 502 when SAP answers with an error, 503 while the SAP connection is known to
     * be down, 500 for any other exception.
     *
     * @param tableName the table whose delta is reset
     * @return the answer of {@link #resetDelta(String)}
     */
    @DeprecatedRoute
    @Operation(summary = "Reset a table's delta subscription (deprecated)",
            description = "Deprecated alias of POST /api/odp/tables/{tableName}/resets. Resets the table's ODP "
                    + "delta subscription in SAP. Synchronous, one SAP call; refused "
                    + "with 409 while a load holds the table.")
    @ApiResponse(responseCode = "200", description = "The delta subscription is reset")
    @ApiResponse(responseCode = "400", description = "The table name is blank or unknown")
    @ApiResponse(responseCode = "409", description = "A load of the table holds its lock")
    @ApiResponse(responseCode = "500",
            description = "Unexpected error, for example the SAP connection is not open yet; the cause is logged")
    @ApiResponse(responseCode = "502", description = "SAP answered the call with an error")
    @ApiResponse(responseCode = "503", description = "SAP cannot be reached")
    @PostMapping("/views/{tableName}/reset")
    public ResponseEntity<Void> resetDeltaAlias(@PathVariable @NotBlank String tableName) {
        return resetDelta(tableName);
    }

    /**
     * Resets the delta of every table on the operation pool, one table after the other. Every table is
     * attempted, also after a failure: a table whose reset fails, including one whose lock a running
     * load holds, is recorded failed with its reason and the next table is reset.
     * <p>
     * Effect, in the background after the 202: one RFC call (JCo) to SAP per table with an ODP service, each
     * resetting that table's ODP delta subscription under its table lock; no Kafka send.
     * The request itself only queues the run.
     * <p>
     * Failure, answered by {@code ControllerExceptionHandler}: 409 while a reset of all tables is queued or running
     * and 503 when the operation queue is full ({@code BolHttpException} with its own status from
     * {@code OperationExecutor}), 500 for any other exception. A failure of a table's reset (SAP error, SAP down,
     * table lock held) is not an HTTP answer: it is recorded in the run, read through
     * {@code GET /api/odp/operations/{id}}.
     *
     * @return 202 with the status of the accepted run and its status URL as {@code Location}; the run's
     * status lists every table with its outcome in {@code tables} and ends DONE with
     * {@code "<n> tables reset"} when every table was reset, FAILED with a cause naming each failed table
     * and its reason otherwise; 409 while a reset of all tables is queued or running
     */
    @Operation(summary = "Reset the delta subscription of every table (destructive)",
            description = "Destructive: resets the delta subscription of every listed table in the background, one "
                    + "after the other; answers 202 with the status URL. Takes one SAP "
                    + "call per table; a table whose reset fails, also one a running load holds, is recorded "
                    + "failed and the next table is reset. Poll GET /api/odp/operations/{id}.")
    @ApiResponse(responseCode = "202", description = "Run accepted; body and Location name its status")
    @ApiResponse(responseCode = "409", description = "A reset of all tables is already queued or running")
    @ApiResponse(responseCode = "500",
            description = "Unexpected error: any failure no other status covers; the cause is logged")
    @ApiResponse(responseCode = "503", description = "The operation queue is full")
    @PostMapping(path = "/tables/resets", produces = MediaType.APPLICATION_JSON_VALUE)
    public ResponseEntity<OperationStatus> resetAllDeltas() {
        List<OdpService<String, ?, ?>> services = tables.tables().stream()
                .flatMap(table -> table.service().stream())
                .toList();
        return OperationController.accepted(operationExecutor.submitTables("reset-all", () -> {
            List<TableOutcome> outcomes = new ArrayList<>();
            List<String> failures = new ArrayList<>();
            for (OdpService<String, ?, ?> service : services) {
                String tableName = service.getTableName();
                try {
                    service.resetDelta();
                    outcomes.add(TableOutcome.done(tableName));
                } catch (TableLockedException e) {
                    String reason = ExceptionUtils.getMessage(e);
                    log.warn("Reset of table {} skipped, the table is busy: {}", tableName, e.getMessage());
                    TableOutcome failed = TableOutcome.failed(tableName, reason);
                    outcomes.add(failed);
                    failures.add(failed.summaryLine());
                } catch (RuntimeException e) {
                    String reason = ExceptionUtils.getMessage(e);
                    log.error("Reset of table {} failed", tableName, e);
                    TableOutcome failed = TableOutcome.failed(tableName, reason);
                    outcomes.add(failed);
                    failures.add(failed.summaryLine());
                }
            }
            String summary = failures.isEmpty()
                    ? services.size() + " tables reset"
                    : "Reset failed for " + failures.size() + " of " + services.size() + " tables: "
                            + String.join("; ", failures);
            return new OperationResult(summary, outcomes);
        }));
    }

    /**
     * Deprecated alias of {@link #resetAllDeltas()}.
     * <p>
     * Effect, in the background: one RFC call (JCo) to SAP per table, resetting its ODP delta subscription; no Kafka
     * send.
     * <p>
     * Failure, answered by {@code ControllerExceptionHandler}: 409 while a reset of all tables is queued or running,
     * 503 when the operation queue is full, 500 for any other exception; a table whose reset fails is recorded in the
     * run, read through {@code GET /api/odp/operations/{id}}.
     *
     * @return the answer of {@link #resetAllDeltas()}
     */
    @DeprecatedRoute
    @Operation(summary = "Reset the delta subscription of every table (deprecated, destructive)",
            description = "Deprecated alias of POST /api/odp/tables/resets. Destructive: resets the delta "
                    + "subscription of every listed table in the background, one after the other; answers 202 "
                    + "with the status URL.")
    @ApiResponse(responseCode = "202", description = "Run accepted; body and Location name its status")
    @ApiResponse(responseCode = "409", description = "A reset of all tables is already queued or running")
    @ApiResponse(responseCode = "500",
            description = "Unexpected error: any failure no other status covers; the cause is logged")
    @ApiResponse(responseCode = "503", description = "The operation queue is full")
    @PostMapping(path = "/views/resetAll", produces = MediaType.APPLICATION_JSON_VALUE)
    public ResponseEntity<OperationStatus> resetAllDeltasAlias() {
        return resetAllDeltas();
    }

    /**
     * Resets the delta subscription of the table, the one its loads use.
     * <p>
     * Effect: through {@code MaintenanceOdpService}, calls SAP over RFC (JCo) once to reset the table's ODP delta
     * subscription, under the table lock taken without waiting; no Kafka send.
     * <p>
     * Failure, answered by {@code ControllerExceptionHandler}: 400 when no ODP service serves the table
     * ({@code BolHttpException} from {@code MaintenanceOdpService}, before any SAP call) or the name is blank, 409
     * while a load of the table holds its lock ({@code TableLockedException}), 502 when SAP answers the RFC with an
     * error or an error row in {@code ET_RETURN} ({@code BolUpstreamErrorException}), 503 while the SAP connection is
     * known to be down ({@code BolRuntimeConditionException}), 500 for any other exception.
     *
     * @param name the table name, without the {@code ZVCI} prefix of the view
     * @return 200 once the delta is reset; 400 when no ODP service serves the table
     */
    @Operation(summary = "Reset a table's delta subscription (maintenance)",
            description = "Resets the delta subscription of the table, the one its loads use (same subscriber and "
                    + "process); name is the table name without the ZVCI prefix of the view. "
                    + "Synchronous, one SAP call.")
    @ApiResponse(responseCode = "200", description = "The delta subscription is reset")
    @ApiResponse(responseCode = "400", description = "No ODP service serves the table")
    @ApiResponse(responseCode = "409", description = "A load of the table holds the table lock")
    @ApiResponse(responseCode = "500",
            description = "Unexpected error, for example the SAP connection is not open yet; the cause is logged")
    @ApiResponse(responseCode = "502", description = "SAP answered the call with an error")
    @ApiResponse(responseCode = "503", description = "SAP cannot be reached")
    @PostMapping("/maintenance/views/{name}/reset")
    public ResponseEntity<Void> resetDeltaMaintenance(@PathVariable @NotBlank String name) {
        maintenanceOdpService.resetDelta(name);
        return ResponseEntity.ok().build();
    }
}
