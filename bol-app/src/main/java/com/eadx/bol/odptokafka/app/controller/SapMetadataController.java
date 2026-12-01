package com.eadx.bol.odptokafka.app.controller;

import com.eadx.bol.odptokafka.adapter.odp.OdpConnector;
import com.eadx.bol.odptokafka.adapter.odp.OdpViewXsd;
import com.eadx.bol.odptokafka.adapter.table.TableCatalog;
import com.eadx.bol.odptokafka.adapter.table.TableDefinition;
import com.eadx.bol.odptokafka.adapter.util.XsdData;
import com.eadx.bol.odptokafka.app.controller.response.TableResponse;
import com.eadx.bol.odptokafka.app.error.http.BolHttpException;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.responses.ApiResponse;
import io.swagger.v3.oas.annotations.tags.Tag;
import jakarta.servlet.http.HttpServletResponse;
import jakarta.validation.constraints.NotBlank;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.core.io.InputStreamResource;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.servlet.mvc.method.annotation.StreamingResponseBody;

import java.io.IOException;
import java.io.InputStream;
import java.util.List;
import java.util.zip.ZipEntry;
import java.util.zip.ZipOutputStream;

import static com.eadx.bol.odptokafka.adapter.util.XsdFileNames.generateXsdFileName;
import static com.eadx.bol.odptokafka.app.utils.TableUtils.s4TableNames;

/**
 * The SAP metadata resource: the configured tables, the search of SAP tables by name, and the XSD of a table's
 * view, of a configured view or of every view as a zip. The search calls SAP through the {@link OdpConnector},
 * the XSDs through the {@link OdpViewXsd}.
 */
@RestController
@Tag(name = "SAP metadata", description = "Lists the configured tables, searches SAP tables by name and reads the XSDs of the views.")
@RequestMapping(path = "api/odp")
@RequiredArgsConstructor
@Slf4j
@org.springframework.boot.autoconfigure.condition.ConditionalOnProperty(name = "odp.services.enabled", havingValue = "true")
public class SapMetadataController {

    private final OdpConnector odpConnector;
    private final OdpViewXsd odpViewXsd;
    private final TableCatalog catalog;

    /**
     * Answers the S/4 tables the table catalog holds, in catalog order; SAP and Kafka are not
     * touched. A request carrying the parameter {@code search} is routed to
     * {@link #getTablesBySearchString(String)} instead.
     * <p>
     * Failure, answered by {@code ControllerExceptionHandler}: 500 for any exception; the method has no failure
     * answer of its own.
     *
     * @return 200 with the configured table names
     */
    @Operation(summary = "List the configured tables",
            description = "Answers the S/4 tables the application is configured for, without calling SAP. With "
                    + "the parameter search the request is answered by the table search instead.")
    @ApiResponse(responseCode = "200", description = "The configured table names")
    @ApiResponse(responseCode = "500",
            description = "Unexpected error: any failure no other status covers; the cause is logged")
    @GetMapping(path = "/tables", produces = MediaType.APPLICATION_JSON_VALUE)
    public ResponseEntity<List<String>> getTableNames() {
        return ResponseEntity.ok(s4TableNames(catalog.all()));
    }

    /**
     * Searches the SAP tables whose name matches the search string.
     * <p>
     * Effect: calls SAP over RFC (JCo) once, function module {@code ZGET_TABLE_NAMES}, and only reads; no Kafka
     * send.
     * <p>
     * Failure, answered by {@code ControllerExceptionHandler}: 502 when SAP answers the call with an error
     * ({@code BolUpstreamErrorException}), 503 while the SAP connection is down and being retried
     * ({@code BolRuntimeConditionException}), 500 when the function module is missing or the SAP connection is not
     * open yet ({@code BolRuntimeException}) and for any other exception.
     *
     * @param search the search string SAP matches table names against
     * @return 200 with the matching tables and their descriptions
     */
    @Operation(summary = "Search SAP tables by name",
            description = "Asks SAP for the tables whose name matches the search string and answers them with "
                    + "their descriptions; synchronous, one SAP call.")
    @ApiResponse(responseCode = "200", description = "The matching tables")
    @ApiResponse(responseCode = "500",
            description = "The SAP connection is not open yet, the function module is missing, or an unexpected "
                    + "error; the cause is logged")
    @ApiResponse(responseCode = "502", description = "SAP answered the call with an error")
    @ApiResponse(responseCode = "503", description = "SAP cannot be reached")
    @GetMapping(path = "/tables", params = "search", produces = MediaType.APPLICATION_JSON_VALUE)
    public ResponseEntity<List<TableResponse>> getTablesBySearchString(@RequestParam("search") String search) {
        return ResponseEntity.ok(odpConnector.getTables(search).stream().map(TableResponse::from).toList());
    }

    /**
     * Deprecated alias of {@link #getTablesBySearchString(String)}.
     * <p>
     * Effect: one RFC call (JCo) to SAP that searches table names; no Kafka send.
     * <p>
     * Failure, answered by {@code ControllerExceptionHandler}: 502 when SAP answers with an error, 503 while the SAP
     * connection is down and being retried, 500 for a missing function module, a SAP connection not open yet and
     * any other exception.
     *
     * @param searchString the search string
     * @return the answer of {@link #getTablesBySearchString(String)}
     */
    @DeprecatedRoute
    @Operation(summary = "Search SAP tables by name (deprecated)",
            description = "Deprecated alias of GET /api/odp/tables?search={searchString}; synchronous, one SAP "
                    + "call.")
    @ApiResponse(responseCode = "200", description = "The matching tables")
    @ApiResponse(responseCode = "500",
            description = "The SAP connection is not open yet, the function module is missing, or an unexpected "
                    + "error; the cause is logged")
    @ApiResponse(responseCode = "502", description = "SAP answered the call with an error")
    @ApiResponse(responseCode = "503", description = "SAP cannot be reached")
    @GetMapping(path = "/tables/{searchString}", produces = MediaType.APPLICATION_JSON_VALUE)
    public ResponseEntity<List<TableResponse>> getTablesBySearchStringAlias(@PathVariable String searchString) {
        return getTablesBySearchString(searchString);
    }

    /**
     * Fetches from SAP the XSD of the configured view of the table, one RFC call; nothing is sent to Kafka.
     * <p>
     * Failure, answered by {@code ControllerExceptionHandler}: 400 when no configured view belongs to the table
     * ({@code BolValidationException} from the view lookup; SAP is not called then), 502 when SAP answers the call
     * with an error ({@code BolUpstreamErrorException}), 503 while the SAP connection is down and being retried
     * ({@code BolRuntimeConditionException}), 500 when SAP returns an empty XSD, the function module is missing or
     * the SAP connection is not open yet ({@code BolRuntimeException}) and for any other exception.
     *
     * @param tableName the table, compared case-insensitively with the configured tables
     * @return 200 with the XSD as an octet stream
     */
    @Operation(summary = "Read the XSD of a table's view",
            description = "Fetches the XSD of the table's ODP view from SAP and answers it as an octet stream; "
                    + "synchronous, one SAP call.")
    @ApiResponse(responseCode = "200", description = "The XSD")
    @ApiResponse(responseCode = "400", description = "The table has no configured view")
    @ApiResponse(responseCode = "500", description = "SAP returned no XSD for the view")
    @ApiResponse(responseCode = "502", description = "SAP answered the call with an error")
    @ApiResponse(responseCode = "503", description = "SAP cannot be reached")
    @GetMapping("/tables/{tableName}/xsd")
    public ResponseEntity<InputStreamResource> getTableXsd(@PathVariable @NotBlank String tableName) {
        String viewName = catalog.require(tableName).getViewName();
        InputStream xsd = odpViewXsd.fetchXsd(viewName);
        return ResponseEntity.ok()
                .contentType(MediaType.APPLICATION_OCTET_STREAM)
                .body(new InputStreamResource(xsd));
    }

    /**
     * Serves the XSD of one configured view as SAP describes it.
     * <p>
     * Effect: calls SAP over RFC (JCo) once to fetch the view's XSD, only for a configured view; no Kafka send.
     * <p>
     * Failure, answered by {@code ControllerExceptionHandler}: 404 when no configured view carries the name
     * ({@code BolHttpException} from this method, before any SAP call), 502 when SAP answers the call with an error
     * ({@code BolUpstreamErrorException}), 503 while the SAP connection is down and being retried
     * ({@code BolRuntimeConditionException}), 500 when SAP returns an empty XSD, the function module is missing or
     * the SAP connection is not open yet ({@code BolRuntimeException}) and for any other exception.
     *
     * @param viewName the SAP view name of a table definition in the {@link TableCatalog}, compared case-insensitively
     * @return the XSD as an octet stream
     * @throws BolHttpException with 404 when no configured view carries the name; SAP is not called then
     */
    @Operation(summary = "Read the XSD of a configured view",
            description = "Fetches the XSD of the named configured view from SAP and answers it as an octet "
                    + "stream; synchronous, one SAP call. SAP is not called for a view that is not "
                    + "configured.")
    @ApiResponse(responseCode = "200", description = "The XSD")
    @ApiResponse(responseCode = "400", description = "The view name is blank")
    @ApiResponse(responseCode = "404", description = "No configured view carries the name")
    @ApiResponse(responseCode = "500",
            description = "SAP returned an empty XSD, the function module is missing, the SAP connection is not "
                    + "open yet, or an unexpected error; the cause is logged")
    @ApiResponse(responseCode = "502", description = "SAP answered the call with an error")
    @ApiResponse(responseCode = "503", description = "SAP cannot be reached")
    @GetMapping("/views/{viewName}/xsd")
    public ResponseEntity<InputStreamResource> getViewXsd(@PathVariable @NotBlank String viewName) {
        if (!isConfiguredView(viewName)) {
            throw BolHttpException.notFound("Unknown view name: " + viewName);
        }
        InputStream xsd = odpViewXsd.fetchXsd(viewName);
        return ResponseEntity.ok()
                .contentType(MediaType.APPLICATION_OCTET_STREAM)
                .body(new InputStreamResource(xsd));
    }

    /** Whether a table definition of the catalog carries the view name, compared case-insensitively. */
    private boolean isConfiguredView(String viewName) {
        for (TableDefinition definition : catalog.all()) {
            if (definition.getViewName().equalsIgnoreCase(viewName)) {
                return true;
            }
        }
        return false;
    }

    /**
     * Returns a zip of every view's XSD, fetched from SAP one view after the other, read and written
     * into the archive entry {@code <TABLE>__<VIEW>.xsd}, off the request thread.
     * <p>
     * Effect: one RFC call (JCo) to SAP per configured view, reading only; no Kafka send.
     * <p>
     * Failure, answered by {@code ControllerExceptionHandler}: 502 naming the view when the XSD of a view cannot be
     * read ({@code BolHttpException} from this method). A SAP failure of a view ({@code BolUpstreamErrorException}
     * 502, {@code BolRuntimeConditionException} 503 while the SAP connection is down and being retried,
     * {@code BolRuntimeException} 500 for an empty XSD, a missing function module or a SAP connection not open yet)
     * and any other runtime exception (500) also end the stream and reach the handler. Every runtime failure first
     * resets the response while nothing is committed yet, so the error answer carries no zip headers. Once bytes of
     * the zip have gone out, no status can follow: the response is cut. A client that closes the connection while
     * the zip is written is logged at INFO naming the view and gets no answer: the {@code IOException} of the write
     * leaves the stream unchanged, without a 502 of the view.
     *
     * @return 200 with the streamed {@code application/zip} body as {@code xsd.zip}; a view whose XSD cannot
     * be read answers 502 naming it while nothing is committed yet, and cuts the response after that
     */
    @Operation(summary = "Download the XSDs of all views as a zip",
            description = "Returns a zip with the XSD of every configured view, fetched from SAP one view after "
                    + "the other, so it takes one SAP call per view. A view whose XSD cannot be read "
                    + "answers 502 naming it while nothing is sent yet, and cuts the response after that.")
    @ApiResponse(responseCode = "200", description = "The zip, as xsd.zip")
    @ApiResponse(responseCode = "500",
            description = "A view's XSD is empty, the function module is missing, the SAP connection is not open "
                    + "yet, or an unexpected error, while nothing of the zip is sent yet; the cause is logged")
    @ApiResponse(responseCode = "502", description = "The XSD of a view cannot be read, or SAP answered with an error")
    @ApiResponse(responseCode = "503", description = "SAP cannot be reached")
    @GetMapping(value = "/views/xsd", produces = "application/zip")
    public ResponseEntity<StreamingResponseBody> getAllXsds(HttpServletResponse response) {
        StreamingResponseBody body = outputStream -> {
            ZipOutputStream zipOutputStream = new ZipOutputStream(outputStream);
            for (TableDefinition definition : catalog.all()) {
                try {
                    writeXsdEntry(zipOutputStream, definition);
                } catch (RuntimeException e) {
                    if (!response.isCommitted()) {
                        // nothing has gone out: drop the zip headers and bytes so the error answer is written in their place
                        response.reset();
                    }
                    throw e;
                }
            }
            zipOutputStream.finish();
        };
        return ResponseEntity.ok()
                .contentType(MediaType.parseMediaType("application/zip"))
                .header(HttpHeaders.CONTENT_DISPOSITION, "attachment; filename=xsd.zip")
                .body(body);
    }

    private void writeXsdEntry(ZipOutputStream zipOutputStream, TableDefinition viewClassType) throws IOException {
        String viewName = viewClassType.getViewName();
        byte[] xsd;
        try (InputStream inputStream = odpViewXsd.fetchXsd(viewName)) {
            xsd = inputStream.readAllBytes();
        } catch (IOException e) {
            log.error("XSD zip export failed at view {}", viewName, e);
            throw new BolHttpException("XSD of view " + viewName + " could not be read: " + e.getMessage(), HttpStatus.BAD_GATEWAY, e);
        }
        try {
            zipOutputStream.putNextEntry(new ZipEntry(generateXsdFileName(new XsdData(viewClassType.getTableName(), viewName, null))));
            zipOutputStream.write(xsd);
            zipOutputStream.closeEntry();
        } catch (IOException e) {
            log.info("XSD zip export ended at view {}: the client closed the connection ({})", viewName, e.getMessage());
            throw e;
        }
    }
}
