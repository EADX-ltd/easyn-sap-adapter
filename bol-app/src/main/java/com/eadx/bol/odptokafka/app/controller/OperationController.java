package com.eadx.bol.odptokafka.app.controller;

import com.eadx.bol.odptokafka.app.error.http.BolHttpException;
import com.eadx.bol.odptokafka.app.operation.OperationStatus;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.responses.ApiResponse;
import io.swagger.v3.oas.annotations.tags.Tag;
import jakarta.validation.constraints.NotBlank;
import lombok.RequiredArgsConstructor;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.servlet.support.ServletUriComponentsBuilder;

import java.net.URI;

/**
 * The operations resource: the status of a bulk operation (a reset of all tables or a creation of all views)
 * that another controller accepted with 202, and the 202 answer itself, whose {@code Location} names that
 * status.
 */
@RestController
@Tag(name = "Operations", description = "Reads the status of a bulk operation started by another route.")
@RequestMapping(path = "api/odp")
@RequiredArgsConstructor
@org.springframework.boot.autoconfigure.condition.ConditionalOnProperty(name = "odp.services.enabled", havingValue = "true")
public class OperationController {

    private final OperationExecutor operationExecutor;

    /**
     * Reads the status of an operation accepted by {@code POST /api/odp/tables/resets} or
     * {@code POST /api/odp/views}.
     * <p>
     * Effect: reads the status the {@code OperationExecutor} keeps in memory. Touches neither SAP nor Kafka.
     * <p>
     * Failure, answered by {@code ControllerExceptionHandler}: 404 when no operation has the id or its finished
     * status is no longer kept ({@code BolHttpException} from this method), 500 for any other exception.
     *
     * @param id the id of the operation, as in the 202 answer and its {@code Location}
     * @return 200 with the operation's status (QUEUED, RUNNING, DONE with {@code outcome}, FAILED with
     * {@code cause}); 404 when no operation has the id or its finished status is no longer kept
     */
    @Operation(summary = "Read the status of a bulk operation",
            description = "Reads the status of a reset of all tables or a creation of all views: QUEUED, RUNNING, "
                    + "DONE with its outcome or FAILED with its cause, with each table's outcome. Synchronous, "
                    + "no SAP call.")
    @ApiResponse(responseCode = "200", description = "The operation's status")
    @ApiResponse(responseCode = "400", description = "The id is blank")
    @ApiResponse(responseCode = "404", description = "No operation has the id, or its finished status is no longer kept")
    @ApiResponse(responseCode = "500", description = "Unexpected error: any failure no other status covers; the cause is logged")
    @GetMapping(path = "/operations/{id}", produces = MediaType.APPLICATION_JSON_VALUE)
    public ResponseEntity<OperationStatus> operationStatus(@PathVariable @NotBlank String id) {
        return operationExecutor.status(id)
                .map(ResponseEntity::ok)
                .orElseThrow(() -> BolHttpException.notFound("No operation with id " + id));
    }

    /**
     * Builds the 202 answer to an accepted bulk operation: its status as body and the status URL
     * {@code /api/odp/operations/{id}} as {@code Location}.
     *
     * @param accepted the status of the accepted operation
     * @return 202 with the status and its {@code Location}
     */
    static ResponseEntity<OperationStatus> accepted(OperationStatus accepted) {
        URI location = ServletUriComponentsBuilder.fromCurrentContextPath()
                .path("/api/odp/operations/{id}")
                .buildAndExpand(accepted.id())
                .toUri();
        return ResponseEntity.accepted().location(location).body(accepted);
    }
}
