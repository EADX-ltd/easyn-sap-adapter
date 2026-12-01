package com.eadx.bol.odptokafka.app.controller;

import com.eadx.bol.odptokafka.adapter.service.base.OdpService;
import com.eadx.bol.odptokafka.adapter.table.TableCatalog;
import com.eadx.bol.odptokafka.app.controller.response.RecordCountResponse;
import com.eadx.bol.odptokafka.app.error.http.BolHttpException;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.responses.ApiResponse;
import io.swagger.v3.oas.annotations.tags.Tag;
import jakarta.validation.constraints.NotBlank;
import lombok.RequiredArgsConstructor;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

/**
 * The record resource: the record count of a table in SAP. The service that counts comes from the
 * {@link TableCatalog}.
 */
@RestController
@Tag(name = "Records", description = "Counts a table's records in SAP.")
@RequestMapping(path = "api/odp")
@RequiredArgsConstructor
@org.springframework.boot.autoconfigure.condition.ConditionalOnProperty(name = "odp.services.enabled", havingValue = "true")
public class RecordController {

    /** The role's tables: each table's service, looked up by any spelling of its name. */
    private final TableCatalog tables;

    /**
     * Deprecated alias of {@link #getSapRecordCount(String, String, String, String, String)}.
     * <p>
     * Effect: one RFC call (JCo) to SAP that counts the table's records; no Kafka send.
     * <p>
     * Failure, answered by {@code ControllerExceptionHandler}: 400 for an unknown table, a free-form {@code filter}
     * or a field, operator or value the filter rules refuse, all before the SAP call; 503 while the SAP connection is
     * down and being retried; 502 when SAP answers the call with an error; 500 for any other exception.
     *
     * @param tableName the table whose records are counted
     * @param filter    the refused free-form filter
     * @param field     the field of the filter
     * @param operator  the operator of the filter
     * @param value     the value of the filter
     * @return the answer of {@link #getSapRecordCount(String, String, String, String, String)}
     */
    @DeprecatedRoute
    @Operation(summary = "Count a table's records in SAP (deprecated)",
            description = "Deprecated alias of GET /api/odp/tables/{tableName}/record-count; synchronous, one "
                    + "SAP call.")
    @ApiResponse(responseCode = "200", description = "The record count")
    @ApiResponse(responseCode = "400", description = "Unknown table, or a free-form filter")
    @ApiResponse(responseCode = "500", description = "Unexpected error: any failure no other status covers; the cause is logged")
    @ApiResponse(responseCode = "502", description = "SAP answered the call with an error")
    @ApiResponse(responseCode = "503", description = "SAP cannot be reached")
    @GetMapping(path = "/views/{tableName}/recordCount", produces = MediaType.APPLICATION_JSON_VALUE)
    public ResponseEntity<RecordCountResponse> getSapRecordCountAlias(@PathVariable @NotBlank String tableName,
                                                                      @RequestParam(name = "filter", required = false) String filter,
                                                                      @RequestParam(name = "field", required = false) String field,
                                                                      @RequestParam(name = "operator", required = false) String operator,
                                                                      @RequestParam(name = "value", required = false) String value) {
        return getSapRecordCount(tableName, filter, field, operator, value);
    }

    /**
     * Counts the table's records in SAP, optionally filtered by one field.
     * <p>
     * Effect: calls SAP over RFC (JCo) once, function module {@code ZGET_TABLE_RECORDS}, to count the table's
     * records under the optional condition; it only reads, no Kafka send.
     * <p>
     * Failure, answered by {@code ControllerExceptionHandler}: 400 for a free-form {@code filter}
     * ({@code BolHttpException} from this method), an unknown table ({@code BolHttpException} from the table lookup)
     * or a field, operator or value the table's filter rules refuse ({@code BolValidationException}), all before the
     * SAP call; 503 while the SAP connection is down and being retried ({@code BolRuntimeConditionException});
     * 502 when SAP answers the call with an error ({@code BolUpstreamErrorException}); 500 when the function module
     * is missing or the SAP connection is not open yet, and for any other exception.
     *
     * @param tableName the table whose records are counted
     * @param filter    a free-form filter, refused with 400
     * @param field     the field of the filter
     * @param operator  the operator of the filter
     * @param value     the value of the filter
     * @return 200 with the record count
     */
    @Operation(summary = "Count a table's records in SAP",
            description = "Counts the table's records in SAP, optionally filtered by one field, operator and "
                    + "value; a free-form filter is refused. Synchronous, one SAP call; on a large table it "
                    + "can take as long as SAP needs to count.")
    @ApiResponse(responseCode = "200", description = "The record count")
    @ApiResponse(responseCode = "400", description = "Unknown table, or a free-form filter")
    @ApiResponse(responseCode = "500", description = "Unexpected error: any failure no other status covers; the cause is logged")
    @ApiResponse(responseCode = "502", description = "SAP answered the call with an error")
    @ApiResponse(responseCode = "503", description = "SAP cannot be reached")
    @GetMapping(path = "/tables/{tableName}/record-count", produces = MediaType.APPLICATION_JSON_VALUE)
    public ResponseEntity<RecordCountResponse> getSapRecordCount(@PathVariable @NotBlank String tableName,
                                                                 @RequestParam(name = "filter", required = false) String filter,
                                                                 @RequestParam(name = "field", required = false) String field,
                                                                 @RequestParam(name = "operator", required = false) String operator,
                                                                 @RequestParam(name = "value", required = false) String value) {
        if (filter != null) {
            throw new BolHttpException("Free-form record-count filters are not accepted; use the parameters field, operator and value", HttpStatus.BAD_REQUEST);
        }
        OdpService<String, ?, ?> odpService = TableLookup.service(tables, tableName);
        Long sapRecordCount = odpService.getSapRecordCount(field, operator, value);
        return ResponseEntity.ok(new RecordCountResponse(sapRecordCount));
    }
}
