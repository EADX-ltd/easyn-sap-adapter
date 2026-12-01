package com.eadx.bol.odptokafka.app.csv;

import com.eadx.bol.odptokafka.adapter.common.ViewClassTypeAware;
import com.eadx.bol.odptokafka.app.error.http.BolHttpException;
import com.fasterxml.jackson.databind.MappingIterator;
import com.fasterxml.jackson.dataformat.csv.CsvMapper;
import com.fasterxml.jackson.dataformat.csv.CsvSchema;
import lombok.RequiredArgsConstructor;
import org.apache.commons.lang3.exception.ExceptionUtils;
import org.springframework.stereotype.Service;
import org.springframework.web.multipart.MultipartFile;

import java.io.IOException;
import java.io.InputStream;
import java.util.ArrayList;
import java.util.List;
import java.util.function.Consumer;

/**
 * Parses an uploaded {@code ;}-separated CSV file with a header row into the DTOs of a table: reads the
 * upload as a stream with the DTO class's CSV schema and hands the parsed rows on chunk by chunk.
 */
@Service
@RequiredArgsConstructor
public class CsvProcessor {
    /** The configured mapper, with the SAP number, date and flag deserializers. */
    private final CsvMapper csvMapper;

    /**
     * Parses the file row by row and hands the rows to {@code chunkSink} in file order, at most
     * {@code chunkSize} at a time, so that at most one chunk of DTOs is held. The chunk consumer returns
     * only once the chunk is dealt with; parsing goes on after it. A file without rows calls the chunk
     * consumer never. A row that cannot be parsed ends the import with 400; chunks handed over before it stay
     * handed over.
     *
     * @param file               the uploaded CSV file
     * @param tableName          the table the file belongs to, for the log and the error message
     * @param viewClassTypeAware names the DTO class whose CSV schema the header follows
     * @param chunkSize          rows per chunk, at least 1
     * @param chunkSink          receives each non-empty chunk of parsed rows
     * @param <T>                the DTO type of the table
     */
    public <T> void processCsv(MultipartFile file, String tableName, ViewClassTypeAware viewClassTypeAware,
                               int chunkSize, Consumer<List<T>> chunkSink) {
        if (chunkSize < 1) {
            throw new IllegalArgumentException("CSV chunk size must be at least 1, was " + chunkSize);
        }
        Class<?> classType = viewClassTypeAware.getClassType();
        CsvSchema headerSchema = csvMapper
                .schemaFor(classType)
                .withHeader()
                .withColumnSeparator(';');

        try (InputStream input = file.getInputStream();
             MappingIterator<T> rows = csvMapper.readerFor(classType).with(headerSchema).readValues(input)) {
            List<T> chunk = new ArrayList<>(chunkSize);
            while (rows.hasNextValue()) {
                chunk.add(rows.nextValue());
                if (chunk.size() == chunkSize) {
                    chunkSink.accept(chunk);
                    chunk = new ArrayList<>(chunkSize);
                }
            }
            if (!chunk.isEmpty()) {
                chunkSink.accept(chunk);
            }
        } catch (IOException e) {
            throw BolHttpException.badRequest(
                    "CSV file for table " + tableName + " cannot be read: " + ExceptionUtils.getMessage(e), e);
        }
    }
}
