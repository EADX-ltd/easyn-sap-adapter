package com.eadx.bol.odptokafka.app.replay;

import com.fasterxml.jackson.databind.JsonNode;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.io.FilterInputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.zip.GZIPOutputStream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Reading a recorded call file closes its raw stream whether the read fails or succeeds; checked through the opener
 * seam of {@link OdpCallRecords}, so it holds on every OS. The expected close counts are the reader's own: a plain
 * record's stream is closed twice (Jackson's {@code readTree} closes its source, then the reader's try-with-resources),
 * a gzipped one once ({@code GZIPInputStream} ignores the repeat), and a failed gzip open once.
 */
class OdpCallRecordsTest {

    private static final String RECORD = "{\"seq\":1,\"function\":\"RODPS_REPL_ODP_FETCH_COLUMN\"}";

    @TempDir
    Path dir;

    private final AtomicInteger closes = new AtomicInteger();

    private final OdpCallRecords.RawOpener raw = p -> new FilterInputStream(Files.newInputStream(p)) {
        @Override
        public void close() throws IOException {
            closes.incrementAndGet();
            super.close();
        }
    };

    @Test
    @DisplayName("a .gz record that is not gzip fails naming the file and closes its raw stream")
    void nonGzipRecordFailsNamingTheFile() throws IOException {
        Path f = dir.resolve("0001-RODPS_REPL_ODP_FETCH_COLUMN.json.gz");
        Files.writeString(f, "{\"seq\":1}", StandardCharsets.UTF_8);

        IOException e = assertThrows(IOException.class, () -> OdpCallRecords.read(f, raw));

        assertTrue(e.getMessage().contains(f.getFileName().toString()), "the message names the record file");
        assertEquals(1, closes.get(), "record file " + f.getFileName() + ": closes of its raw stream");
    }

    @ParameterizedTest(name = "{0}")
    @CsvSource({"0001-RODPS_REPL_ODP_FETCH_COLUMN.json, 2", "0001-RODPS_REPL_ODP_FETCH_COLUMN.json.gz, 1"})
    @DisplayName("a readable record file is read and its raw stream closed")
    void readRecordClosesItsRawStream(String fileName, int expectedCloses) throws IOException {
        Path f = dir.resolve(fileName);
        byte[] bytes = RECORD.getBytes(StandardCharsets.UTF_8);
        if (fileName.endsWith(".gz")) {
            try (OutputStream out = new GZIPOutputStream(Files.newOutputStream(f))) {
                out.write(bytes);
            }
        } else {
            Files.write(f, bytes);
        }

        JsonNode j = OdpCallRecords.read(f, raw);

        assertEquals(1, j.get("seq").asInt(), "record file " + fileName + ": field seq");
        assertEquals(expectedCloses, closes.get(), "record file " + fileName + ": closes of its raw stream");
    }
}
