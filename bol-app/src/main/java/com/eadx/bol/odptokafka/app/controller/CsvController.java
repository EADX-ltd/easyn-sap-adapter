package com.eadx.bol.odptokafka.app.controller;

import com.eadx.bol.odptokafka.common.exception.BolUpstreamUnavailableException;
import com.eadx.bol.odptokafka.adapter.kafka.producer.base.KafkaProducer;
import com.eadx.bol.odptokafka.adapter.service.base.CsvBatchProperties;
import com.eadx.bol.odptokafka.adapter.table.TableCatalog;
import com.eadx.bol.odptokafka.app.csv.CsvProcessor;
import com.eadx.bol.odptokafka.app.error.http.BolHttpException;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.responses.ApiResponse;
import io.swagger.v3.oas.annotations.tags.Tag;
import jakarta.validation.constraints.NotBlank;
import lombok.RequiredArgsConstructor;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestPart;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.multipart.MultipartFile;

import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;

/**
 * The CSV resource: imports an uploaded CSV file into the table's topic in chunks. Each table's producer comes from
 * the {@link TableCatalog}; the {@link CsvProcessor} parses the upload.
 */
@RestController
@Tag(name = "CSV", description = "Imports CSV files into a table's topic.")
@RequestMapping(path = "api/odp")
@RequiredArgsConstructor
@EnableConfigurationProperties(CsvBatchProperties.class)
@org.springframework.boot.autoconfigure.condition.ConditionalOnProperty(name = "odp.services.enabled", havingValue = "true")
public class CsvController {

    /** The role's tables: each table's producer, looked up by any spelling of its name. */
    private final TableCatalog tables;
    private final CsvProcessor csvProcessor;
    /** Rows the CSV import parses and sends at a time, from {@code csv.file.batch.size}. */
    private final CsvBatchProperties csvBatch;

    /**
     * Deprecated alias of {@link #importCsv(String, MultipartFile)}.
     * <p>
     * Effect: sends the file's rows to the table's Kafka topic through its producer; no SAP call.
     * <p>
     * Failure, answered by {@code ControllerExceptionHandler}: 400 for a missing, empty, unreadable or unparsable
     * file or a table without a producer; 413 for an upload over the multipart size limit; 503 when a Kafka send
     * fails ({@code BolUpstreamUnavailableException}; chunks sent before it stay sent); 500 for any other exception.
     *
     * @param tableName the table whose producer sends the rows
     * @param file      the CSV file
     * @return the answer of {@link #importCsv(String, MultipartFile)}
     * @throws BolHttpException with 400 for an empty part {@code file}, a table name the catalog does not know or
     *                          whose table has no producer, and a file that cannot be read or a row that cannot be
     *                          parsed, as {@link #importCsv(String, MultipartFile)} raises them
     */
    @DeprecatedRoute
    @Operation(summary = "Import a CSV file into a table's topic (deprecated)",
            description = "Deprecated alias of POST /api/odp/tables/{tableName}/records. Parses the uploaded "
                    + "CSV file and sends its rows to the table's topic in chunks; synchronous, answers once "
                    + "every row is sent.")
    @ApiResponse(responseCode = "200", description = "Every row is sent")
    @ApiResponse(responseCode = "400", description = "Part file missing, empty or unreadable, or a table without a producer")
    @ApiResponse(responseCode = "413", description = "The upload is over the multipart size limit")
    @ApiResponse(responseCode = "500", description = "Unexpected error: any failure no other status covers; the cause is logged")
    @ApiResponse(responseCode = "503", description = "A send to Kafka failed; chunks sent before it stay sent")
    @PostMapping(path = "/views/{tableName}/importCsv", consumes = MediaType.MULTIPART_FORM_DATA_VALUE)
    public ResponseEntity<Void> importCsvAlias(@PathVariable @NotBlank String tableName, @RequestPart("file") MultipartFile file) {
        return importCsv(tableName, file);
    }

    /**
     * Imports an uploaded CSV file into the table's topic: the file is parsed and sent in chunks of
     * {@code csv.file.batch.size} rows, each chunk's sends joined before parsing goes on, so at most one
     * chunk of rows is held.
     * <p>
     * Effect: sends the file's rows to the table's Kafka topic through the table's producer; no SAP call.
     * <p>
     * Failure, answered by {@code ControllerExceptionHandler}: 400 for an empty file or a table without a producer
     * ({@code BolHttpException} from this method and the table lookup), for a file that cannot be read or a row that
     * cannot be parsed ({@code BolHttpException} from {@code CsvProcessor}), for a missing part {@code file} (the
     * handler's base class) and for a multipart request the container cannot read ({@code MultipartException});
     * 413 for an upload over the multipart size limit (the handler's base class); 503 when a Kafka send fails
     * ({@code BolUpstreamUnavailableException}; chunks sent before it stay sent); 500 for any other exception.
     *
     * @param tableName the table whose producer sends the rows, in any spelling the table catalog accepts
     * @param file      the {@code ;}-separated CSV file with a header row
     * @return 200 once every row is sent; 400 for an empty or unreadable file or a table without a
     * producer; 503 when a send fails (chunks sent before it stay sent)
     * @throws BolHttpException with 400 for an empty part {@code file} (this method), a table name the catalog does
     *                          not know or whose table has no producer (the table lookup), and a file that cannot be
     *                          read or a row that cannot be parsed ({@code CsvProcessor})
     */
    @Operation(summary = "Import a CSV file into a table's topic",
            description = "Parses the uploaded ;-separated CSV file with a header row and sends its rows to the "
                    + "table's topic in chunks of csv.file.batch.size rows. Synchronous: answers once every row "
                    + "is sent, so it takes as long as the file needs; rows sent before a failure stay sent.")
    @ApiResponse(responseCode = "200", description = "Every row is sent")
    @ApiResponse(responseCode = "400", description = "Part file missing, empty or unreadable, or a table without a producer")
    @ApiResponse(responseCode = "413", description = "The upload is over the multipart size limit")
    @ApiResponse(responseCode = "500", description = "Unexpected error: any failure no other status covers; the cause is logged")
    @ApiResponse(responseCode = "503", description = "A send to Kafka failed; chunks sent before it stay sent")
    @PostMapping(path = "/tables/{tableName}/records", consumes = MediaType.MULTIPART_FORM_DATA_VALUE)
    public ResponseEntity<Void> importCsv(@PathVariable @NotBlank String tableName, @RequestPart("file") MultipartFile file) {
        if (file.isEmpty()) {
            throw BolHttpException.badRequest("Uploaded part file is empty");
        }

        importRows(TableLookup.producer(tables, tableName), file, tableName);
        return ResponseEntity.ok().build();
    }

    private <T> void importRows(KafkaProducer<String, ?, T> kafkaProducer, MultipartFile file, String tableName) {
        csvProcessor.<T>processCsv(file, tableName, kafkaProducer.getDefinition(),
                csvBatch.size(), chunk -> sendChunk(kafkaProducer, tableName, chunk));
    }

    private static <T> void sendChunk(KafkaProducer<String, ?, T> kafkaProducer, String tableName, List<T> chunk) {
        try {
            CompletableFuture.allOf(kafkaProducer.sendBatch(chunk, List.of(), null).toArray(new CompletableFuture<?>[0])).join();
        } catch (CompletionException e) {
            throw new BolUpstreamUnavailableException("Kafka send failed for table " + tableName + ": " + e.getMessage(), e);
        }
    }
}
