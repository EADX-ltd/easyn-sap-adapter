package com.eadx.bol.odptokafka.app.replay;

import com.eadx.bol.odptokafka.adapter.odp.OdpDataProvider;
import com.eadx.bol.odptokafka.adapter.service.base.RowPathAccess;
import com.fasterxml.jackson.databind.JsonNode;
import com.sap.conn.jco.JCoFunction;
import com.sap.conn.jco.JCoTable;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.springframework.kafka.support.SendResult;

import java.io.IOException;
import java.lang.management.ManagementFactory;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Locale;
import java.util.concurrent.CompletableFuture;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;

/**
 * On-demand measurement of the per-row path of an ODP load over the sample recording's table: rows per second and allocated bytes per row
 * of decode, DTO conversion and the producer's batch send, the same chain as {@code AbstractOdpService.loadInternal}.
 * The JCo pages of the recorded fetch calls are built and filled once, outside the timed window, and replayed until a
 * run holds at least {@value #MIN_ROWS_PER_RUN} rows; the template completes every send at once and keeps no record.
 * Three warm-up runs, then the median of five measured runs, printed as one {@code [measure] per-row} line and written
 * to {@code target/measure/per-row.txt}. Its name matches no Surefire include, so the root build compiles it without
 * running it; it runs through {@code -Pbroker-smoke -Dbroker-smoke.tests=PerRowCostMeasurement} and needs no Docker.
 * {@link #fixtureRecords()} hands the records of one pass to the send measurement of the smoke-test tree.
 */
@ExtendWith(NativeJcoLibrary.class)
public class PerRowCostMeasurement {

    private static final int MIN_ROWS_PER_RUN = 200_000;
    private static final int WARM_UPS = 3;
    private static final int RUNS = 5;
    /** The value of {@code kafka.producer.batch.size} in {@code generated.properties} of bol-adapter. */
    private static final int BATCH_SIZE = 500;
    private static final String FETCH_FILE = "\\d{4}-" + OdpCallRecords.FETCH + "\\.json(\\.gz)?";

    private record Page(JCoTable data, String[] columns) {
    }

    private record Pick(String table, int columns) {
    }

    /** A template that completes each send at once and only counts it, so a run holds no records. */
    private static final class CountingKafkaTemplate extends CollectingKafkaTemplate {

        private long count;

        @Override
        public CompletableFuture<SendResult<Object, Object>> send(ProducerRecord<Object, Object> producerRecord) {
            count++;
            return CompletableFuture.completedFuture(new SendResult<>(producerRecord, null));
        }
    }

    @Test
    @DisplayName("per-row path rows per second and bytes per row over the sample table")
    void measure() throws Exception {
        Pick pick = pick();
        List<OdpCallRecords.Call> calls = SampleRecording.calls();
        List<Page> pages = pages(calls);
        int fixtureRows = pages.stream().mapToInt(p -> p.data().getNumRows()).sum();
        assertTrue(fixtureRows > 0, "the fetch pages of " + pick.table() + " hold no rows");
        int passes = (MIN_ROWS_PER_RUN + fixtureRows - 1) / fixtureRows;
        long rowsPerRun = (long) passes * fixtureRows;
        String packageSize = OdpReplayRig.recordedPackageSize(calls);
        com.sun.management.ThreadMXBean threads =
                (com.sun.management.ThreadMXBean) ManagementFactory.getThreadMXBean();

        double[] rowsPerSec = new double[RUNS];
        double[] bytesPerRow = new double[RUNS];
        for (int i = 0; i < WARM_UPS + RUNS; i++) {
            CountingKafkaTemplate template = new CountingKafkaTemplate();
            OdpReplayRig rig = OdpReplayRig.of(pick.table(), mock(OdpDataProvider.class), packageSize, template);
            RowPathAccess.RowSink rowSink = RowPathAccess.rowSink(rig.service(), BATCH_SIZE);

            long bytesBefore = threads.getCurrentThreadAllocatedBytes();
            long start = System.nanoTime();
            long rows = run(pages, passes, rowSink);
            long nanos = System.nanoTime() - start;
            long bytes = threads.getCurrentThreadAllocatedBytes() - bytesBefore;

            assertEquals(rowsPerRun, rows, "rows replayed in one run of " + pick.table());
            assertEquals(rows, template.count, "records sent for the rows of one run of " + pick.table());
            if (i >= WARM_UPS) {
                rowsPerSec[i - WARM_UPS] = rows * 1e9 / nanos;
                bytesPerRow[i - WARM_UPS] = (double) bytes / rows;
            }
        }

        String line = String.format(Locale.ROOT,
                "[measure] per-row table=%s columns=%d rowsPerRun=%d runs=%d medianRowsPerSec=%.0f "
                        + "medianBytesPerRow=%.1f jvm=%s",
                pick.table(), pick.columns(), rowsPerRun, RUNS, median(rowsPerSec), median(bytesPerRow),
                System.getProperty("java.version"));
        System.out.println(line);
        Path out = Path.of(System.getProperty("basedir", "."), "target", "measure", "per-row.txt");
        Files.createDirectories(out.getParent());
        Files.writeString(out, line + System.lineSeparator());
    }

    /**
     * The records the per-row path produces for one pass over the fetch pages of the sample recording, in send order. Needs the native JCo library loaded ({@link NativeJcoLibrary}).
     */
    public static List<ProducerRecord<Object, Object>> fixtureRecords() throws Exception {
        Pick pick = pick();
        List<OdpCallRecords.Call> calls = SampleRecording.calls();
        CollectingKafkaTemplate template = new CollectingKafkaTemplate();
        OdpReplayRig rig = OdpReplayRig.of(pick.table(), mock(OdpDataProvider.class),
                OdpReplayRig.recordedPackageSize(calls), template);
        long rows = run(pages(calls), 1, RowPathAccess.rowSink(rig.service(), BATCH_SIZE));
        assertTrue(rows > 0, "the fetch pages of " + pick.table() + " hold no rows");
        assertEquals(rows, template.sent.size(), "records sent for one pass over " + pick.table());
        return template.sent;
    }

    /** Every row of every page, {@code passes} times over, through the row consumer; returns the number of rows. */
    private static long run(List<Page> pages, int passes, RowPathAccess.RowSink rowSink) throws Exception {
        long rows = 0L;
        for (int p = 0; p < passes; p++) {
            for (Page page : pages) {
                JCoTable data = page.data();
                int n = data.getNumRows();
                data.firstRow();
                for (int r = 0; r < n; r++, data.nextRow()) {
                    rowSink.add(data.getTable(0), page.columns());
                }
                rows += n;
            }
        }
        rowSink.finish();
        return rows;
    }

    /** The recorded data pages, each built as a real JCo function and filled once, with its projection's columns. */
    private static List<Page> pages(List<OdpCallRecords.Call> calls) throws Exception {
        List<Page> pages = new ArrayList<>();
        for (OdpCallRecords.Call c : calls) {
            JsonNode error = c.json().get("error");
            if (!c.function().equals(OdpCallRecords.FETCH) || (error != null && !error.isNull()) || noMoreData(c.json())) {
                continue;
            }
            JCoFunction f = ReplayJcoFunctions.build(c);
            ReplayJcoFunctions.fill(f.getExportParameterList(), c.json().get("export"));
            ReplayJcoFunctions.fill(f.getChangingParameterList(), c.json().get("changing"));
            ReplayJcoFunctions.fill(f.getTableParameterList(), c.json().get("tables"));
            JCoTable data = f.getExportParameterList().getTable("ET_DATA_SET");
            if (data != null) {
                pages.add(new Page(data, RowPathAccess.columns(f.getTableParameterList().getTable("ET_PROJECTION"))));
            }
        }
        return pages;
    }

    /** The sample table with the width of its fetch projection. */
    private static Pick pick() throws IOException {
        return new Pick(SampleRecording.TABLE, projectionWidth(SampleRecording.dir()));
    }

    /** The number of {@code ET_PROJECTION} columns of the table's first data page, or 0 without one. */
    private static int projectionWidth(Path dir) throws IOException {
        List<Path> fetches;
        try (Stream<Path> s = Files.list(dir)) {
            fetches = s.filter(p -> p.getFileName().toString().matches(FETCH_FILE)).sorted().toList();
        }
        for (Path f : fetches) {
            JsonNode call = OdpCallRecords.read(f);
            if (!noMoreData(call)) {
                JsonNode projection = OdpCallRecords.param(call.get("tables"), "ET_PROJECTION");
                return projection == null ? 0 : projection.size();
            }
        }
        return 0;
    }

    private static boolean noMoreData(JsonNode call) {
        JsonNode flag = OdpCallRecords.param(call.get("export"), "E_NO_MORE_DATA");
        return flag != null && "X".equals(flag.asText());
    }

    /** The middle value of {@code values}; the upper of the two middle values for an even count. */
    public static double median(double[] values) {
        double[] sorted = values.clone();
        Arrays.sort(sorted);
        return sorted[sorted.length / 2];
    }
}
