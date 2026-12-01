package com.eadx.bol.odptokafka.app.controller;

import com.eadx.bol.odptokafka.adapter.service.base.OdpService;
import com.eadx.bol.odptokafka.adapter.table.TableCatalog;
import com.eadx.bol.odptokafka.app.error.http.BolHttpException;
import com.eadx.bol.odptokafka.common.util.IdGenerator;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.responses.ApiResponse;
import io.swagger.v3.oas.annotations.tags.Tag;
import jakarta.validation.constraints.NotBlank;
import lombok.RequiredArgsConstructor;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.servlet.support.ServletUriComponentsBuilder;

import java.net.URI;

/**
 * The full-load resource: starts a full load of a table on the full-load pool and answers the status of an
 * accepted load. The table's service comes from the {@link TableCatalog}; the {@link FullLoadExecutor} queues the
 * load and keeps its status.
 */
@RestController
@Tag(name = "Full loads", description = "Starts full loads of tables from SAP and reads the status of a started full load.")
@RequestMapping(path = "api/odp")
@RequiredArgsConstructor
@org.springframework.boot.autoconfigure.condition.ConditionalOnProperty(name = "odp.services.enabled", havingValue = "true")
public class FullLoadController {

    /** The role's tables: each table's service, looked up by any spelling of its name. */
    private final TableCatalog tables;
    private final FullLoadExecutor fullLoadExecutor;
    /** The generator of load ids, the one the slot loads use; each submitted full load draws one. */
    private final IdGenerator idGenerator;

    /**
     * Starts a full load of the table on the full-load pool.
     * <p>
     * Effect, in the background after the 202: the load calls SAP over RFC (JCo) for a full ODP extraction of the
     * table and sends every extracted row to the table's Kafka topic through its producer.
     * The request itself only queues the load.
     * <p>
     * Failure, answered by {@code ControllerExceptionHandler}: 400 for an unknown table ({@code BolHttpException}
     * from the table lookup), 409 when a load of the table is already queued or running and 503 when the full-load
     * queue is full or the full-load executor is stopping ({@code BolHttpException} with its own status from
     * {@code FullLoadExecutor}), 500 for any other exception. A failure of the load itself (SAP, Kafka, or the table lock not freed in time) is not an HTTP answer:
     * the load ends FAILED with its cause, read through {@code GET /api/odp/full-loads/{id}}.
     *
     * @param tableName the table to load
     * @return 202 with the status of the accepted load and its status URL as {@code Location}; 400 for
     * an unknown table, 409 naming the load already queued or running for the table, 503 when the
     * full-load queue is full or the full-load executor is stopping
     */
    @Operation(summary = "Start a full load of a table",
            description = "Queues a full load of the table on the full-load pool and answers at once; the load "
                    + "runs in the background and takes minutes to hours depending on the table. Poll the "
                    + "status URL of the Location header (GET /api/odp/full-loads/{id}).")
    @ApiResponse(responseCode = "202", description = "Load accepted; body and Location name its status")
    @ApiResponse(responseCode = "400", description = "Unknown table")
    @ApiResponse(responseCode = "409", description = "A load of the table is already queued or running")
    @ApiResponse(responseCode = "500", description = "Unexpected error: any failure no other status covers; the cause is logged")
    @ApiResponse(responseCode = "503",
            description = "The full-load queue is full or the full-load executor is stopping")
    @PostMapping(path = "/tables/{tableName}/full-loads", produces = MediaType.APPLICATION_JSON_VALUE)
    public ResponseEntity<FullLoadStatus> loadBatches(@PathVariable @NotBlank String tableName) {
        return submitFullLoad(tableName, "/api/odp/full-loads/{id}");
    }

    /**
     * Deprecated alias of {@link #loadBatches(String)}; its {@code Location} names the deprecated status
     * route {@code /api/odp/fullLoads/{id}}, as before.
     * <p>
     * Effect, in the background: a full ODP extraction from SAP over RFC (JCo), each row sent to the table's Kafka
     * topic.
     * <p>
     * Failure, answered by {@code ControllerExceptionHandler}: 400 for an unknown table, 409 when a load of the table
     * is queued or running, 503 when the full-load queue is full or the full-load executor is stopping, 500 for any
     * other exception; a failed load ends FAILED with its cause, read through {@code GET /api/odp/fullLoads/{id}}.
     *
     * @param tableName the table to load
     * @return the answer of {@link #loadBatches(String)}
     */
    @DeprecatedRoute
    @Operation(summary = "Start a full load of a table (deprecated)",
            description = "Deprecated alias of POST /api/odp/tables/{tableName}/full-loads; its Location names "
                    + "the deprecated status route /api/odp/fullLoads/{id}. Queues the load on the "
                    + "full-load pool and answers at once; the load runs in the background for minutes to "
                    + "hours.")
    @ApiResponse(responseCode = "202", description = "Load accepted; body and Location name its status")
    @ApiResponse(responseCode = "400", description = "Unknown table")
    @ApiResponse(responseCode = "409", description = "A load of the table is already queued or running")
    @ApiResponse(responseCode = "500", description = "Unexpected error: any failure no other status covers; the cause is logged")
    @ApiResponse(responseCode = "503",
            description = "The full-load queue is full or the full-load executor is stopping")
    @PutMapping(path = "/views/{tableName}/fullLoad", produces = MediaType.APPLICATION_JSON_VALUE)
    public ResponseEntity<FullLoadStatus> loadBatchesAlias(@PathVariable @NotBlank String tableName) {
        return submitFullLoad(tableName, "/api/odp/fullLoads/{id}");
    }

    private ResponseEntity<FullLoadStatus> submitFullLoad(String tableName, String statusPath) {
        OdpService<String, ?, ?> odpService = TableLookup.service(tables, tableName);
        Long loadId = idGenerator.generate();
        FullLoadStatus accepted = fullLoadExecutor.submit(tableName,
                () -> odpService.loadBatches(OdpService.ExtractionMode.F, loadId));
        URI location = ServletUriComponentsBuilder.fromCurrentContextPath()
                .path(statusPath)
                .buildAndExpand(accepted.id())
                .toUri();
        return ResponseEntity.accepted().location(location).body(accepted);
    }

    /**
     * Reads the status of a full load accepted by {@link #loadBatches(String)}.
     * <p>
     * Effect: reads the status the {@code FullLoadExecutor} keeps in memory. Touches neither SAP nor Kafka.
     * <p>
     * Failure, answered by {@code ControllerExceptionHandler}: 404 when no load has the id or its finished status is
     * no longer kept ({@code BolHttpException} from this method), 500 for any other exception.
     *
     * @param id the id of the load, as in the 202 answer and its {@code Location}
     * @return 200 with the load's status (QUEUED, RUNNING, DONE with {@code records}, FAILED with
     * {@code cause}); 404 when no load has the id or its finished status is no longer kept
     */
    @Operation(summary = "Read the status of a full load",
            description = "Answers the status of a load accepted by the full-load route: QUEUED, RUNNING, DONE "
                    + "with the record count or FAILED with the cause. Immediate.")
    @ApiResponse(responseCode = "200", description = "The load's status")
    @ApiResponse(responseCode = "400", description = "The id is blank")
    @ApiResponse(responseCode = "404", description = "No load has the id, or its finished status is no longer kept")
    @ApiResponse(responseCode = "500", description = "Unexpected error: any failure no other status covers; the cause is logged")
    @GetMapping(path = "/full-loads/{id}", produces = MediaType.APPLICATION_JSON_VALUE)
    public ResponseEntity<FullLoadStatus> fullLoadStatus(@PathVariable @NotBlank String id) {
        return fullLoadExecutor.status(id)
                .map(ResponseEntity::ok)
                .orElseThrow(() -> BolHttpException.notFound("No full load with id " + id));
    }

    /**
     * Deprecated alias of {@link #fullLoadStatus(String)}.
     * <p>
     * Effect: reads the in-memory status of the load. Touches neither SAP nor Kafka.
     * <p>
     * Failure, answered by {@code ControllerExceptionHandler}: 404 when no load has the id or its finished status is
     * no longer kept, 500 for any other exception.
     *
     * @param id the id of the load
     * @return the answer of {@link #fullLoadStatus(String)}
     */
    @DeprecatedRoute
    @Operation(summary = "Read the status of a full load (deprecated)",
            description = "Deprecated alias of GET /api/odp/full-loads/{id}. Immediate.")
    @ApiResponse(responseCode = "200", description = "The load's status")
    @ApiResponse(responseCode = "400", description = "The id is blank")
    @ApiResponse(responseCode = "404", description = "No load has the id, or its finished status is no longer kept")
    @ApiResponse(responseCode = "500", description = "Unexpected error: any failure no other status covers; the cause is logged")
    @GetMapping(path = "/fullLoads/{id}", produces = MediaType.APPLICATION_JSON_VALUE)
    public ResponseEntity<FullLoadStatus> fullLoadStatusAlias(@PathVariable @NotBlank String id) {
        return fullLoadStatus(id);
    }
}
