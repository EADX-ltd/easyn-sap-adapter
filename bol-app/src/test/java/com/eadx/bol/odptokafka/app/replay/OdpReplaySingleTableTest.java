package com.eadx.bol.odptokafka.app.replay;

import com.eadx.bol.odptokafka.adapter.service.base.OdpService;
import com.sap.conn.jco.JCoFunction;
import com.sap.conn.jco.JCoTable;
import org.apache.avro.specific.SpecificRecord;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.opentest4j.AssertionFailedError;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * Layer 3 SAP-side Replay of one Fixture table, for the behaviours a plain delta of the recorded pages does not show.
 */
@ExtendWith(NativeJcoLibrary.class)
class OdpReplaySingleTableTest {

    private static final String TABLE = SampleRecording.TABLE;
    private static final String RESET = "RODPS_REPL_ODP_RESET";
    /**
     * The captured table L3-16 still runs on: {@link OdpReplayVerifier#verifyDelta} needs a {@code summary.json}, a
     * {@code records.ndjson} and lower-case Avro field names, which the sample recording and schema do not have.
     */
    /** The sample's single key field, from the sample key extractor's contract and the sample's Avro schema. */
    private static final String KEY_FIELD = "SALESORGANIZATION";

    private static Path tableDir() {
        Path dir = SampleRecording.dir();
        assertTrue(Files.isDirectory(dir), "no Fixture directory " + dir);
        return dir;
    }

    @Test
    @DisplayName("L3-04 a page row marked deleted produces a record with the deleted flag header")
    void deletedRowCarriesDeletedFlag() throws Exception {
        List<OdpCallRecords.Call> calls = OdpCallRecords.calls(tableDir());
        ReplayOdpDataProvider replay = new ReplayOdpDataProvider(calls);
        boolean[] marked = {false};
        replay.afterFill = f -> {
            if (!marked[0] && isDataPage(f)) {
                markFirstRowDeleted(f);
                marked[0] = true;
            }
        };
        OdpReplayRig rig = OdpReplayRig.of(TABLE, replay.provider(), OdpReplayRig.recordedPackageSize(calls));

        rig.service().resetDelta();
        rig.service().loadBatches(OdpService.ExtractionMode.D);

        assertTrue(rig.service().getError().isEmpty(), "table " + TABLE + ": the load reports an error");
        assertTrue(marked[0], "table " + TABLE + ": no data page was served to mark a row deleted");
        List<Map<String, String>> headers = rig.template().sent.stream()
                .map(r -> OdpReplayVerifier.headers((ProducerRecord<?, ?>) r)).toList();
        assertEquals(OdpCallRecords.rows(calls).size(), headers.size(), "table " + TABLE + ": records produced vs rows in the pages");
        assertEquals(Set.of("FLAGS"), headers.get(0).keySet(), "table " + TABLE + ": header keys of the record of the deleted row");
        assertTrue(headers.get(0).get("FLAGS").contains("DELETED"), "table " + TABLE + ": FLAGS header names DELETED");
        List<Map<String, String>> rows = OdpCallRecords.rows(calls);
        for (int i = 1; i < rows.size(); i++) {
            Set<String> expected = "D".equals(rows.get(i).get("ODQ_CHANGEMODE")) ? Set.of("FLAGS") : Set.of();
            assertEquals(expected, headers.get(i).keySet(),
                    "table " + TABLE + " row " + i + ": header keys vs the row's recorded ODQ_CHANGEMODE");
        }
    }

    /**
     * SAP pads character values on the right only, so a leading blank is data: the SALESORGANIZATION cell of the first
     * data row is served with a blank in front, and the record key must carry it (the sample's key is its single key
     * field SALESORGANIZATION, escaped) rather than collide with the key of the value without it.
     */
    @Test
    @DisplayName("L3-02 a key part with a leading blank gives a key different from the part without it")
    void keyPartWithLeadingBlankGivesItsOwnKey() throws Exception {
        List<OdpCallRecords.Call> calls = OdpCallRecords.calls(tableDir());
        ReplayOdpDataProvider replay = new ReplayOdpDataProvider(calls);
        String[] original = {null};
        replay.afterFill = f -> {
            if (original[0] == null && isDataPage(f)) {
                original[0] = prefixBlankToFirstRowCell(f, KEY_FIELD);
            }
        };
        OdpReplayRig rig = OdpReplayRig.of(TABLE, replay.provider(), OdpReplayRig.recordedPackageSize(calls));

        rig.service().resetDelta();
        rig.service().loadBatches(OdpService.ExtractionMode.D);

        assertTrue(rig.service().getError().isEmpty(), "table " + TABLE + ": the load reports an error");
        assertTrue(original[0] != null, "table " + TABLE + ": no data page was served to edit the " + KEY_FIELD + " cell");
        String v = original[0];
        assertFalse(v.isEmpty() || v.contains(".") || v.contains("\\"),
                "table " + TABLE + " row 0 field " + KEY_FIELD + ": the recorded value is empty or needs escaping in a key");
        assertFalse(rig.template().sent.isEmpty(), "table " + TABLE + ": no record produced");
        ProducerRecord<?, ?> first = (ProducerRecord<?, ?>) rig.template().sent.get(0);
        String key = String.valueOf(first.key());
        String expected = " " + v;
        String withoutBlank = v;
        assertTrue(expected.equals(key), "table " + TABLE + " row 0: key with a leading blank in " + KEY_FIELD + " vs hand-computed");
        assertFalse(withoutBlank.equals(key), "table " + TABLE + " row 0: key with a leading blank in " + KEY_FIELD + " equals the key without it");
        SpecificRecord value = (SpecificRecord) first.value();
        Object keyValue = value.get(value.getSchema().getField(KEY_FIELD).pos());
        assertTrue((" " + v).equals(String.valueOf(keyValue)),
                "table " + TABLE + " row 0 field " + KEY_FIELD + ": the record value lost its leading blank");
    }

    /** A full load as the slot scheduler runs it: loadBatches(F, loadId); the recorded pages stand in for SAP's answer. */
    @Test
    @DisplayName("L3-05 a full load attaches the load id header to every record")
    void fullLoadCarriesLoadIdHeader() throws Exception {
        List<OdpCallRecords.Call> calls = OdpCallRecords.calls(tableDir()).stream()
                .filter(c -> !c.function().equals("RODPS_REPL_ODP_RESET")).toList();
        ReplayOdpDataProvider replay = new ReplayOdpDataProvider(calls);
        replay.allowedModeOverride = "F";
        OdpReplayRig rig = OdpReplayRig.of(TABLE, replay.provider(), OdpReplayRig.recordedPackageSize(calls));
        long loadId = 4242L;

        long produced = rig.service().loadBatches(OdpService.ExtractionMode.F, loadId);

        assertTrue(rig.service().getError().isEmpty(), "table " + TABLE + ": the load reports an error");
        int rows = OdpCallRecords.rows(calls).size();
        assertTrue(rows > 0, "table " + TABLE + ": the recorded pages hold no row");
        assertEquals((long) rows, produced, "table " + TABLE + ": count returned vs rows in the pages");
        assertEquals(rows, rig.template().sent.size(), "table " + TABLE + ": records produced vs rows in the pages");
        assertEquals(List.of(), replay.importMismatches, "table " + TABLE + ": function-module inputs differing from the recorded ones");
        List<Map<String, String>> recordedRows = OdpCallRecords.rows(calls);
        for (int i = 0; i < rows; i++) {
            Map<String, String> headers = OdpReplayVerifier.headers((ProducerRecord<?, ?>) rig.template().sent.get(i));
            // a row the recording marks deleted also carries the deleted flag header (L3-04)
            Set<String> expectedKeys = "D".equals(recordedRows.get(i).get("ODQ_CHANGEMODE"))
                    ? Set.of("load_id", "FLAGS") : Set.of("load_id");
            assertEquals(expectedKeys, headers.keySet(), "table " + TABLE + " row " + i + ": header keys of a full-load record");
            assertEquals("4242", headers.get("load_id"), "table " + TABLE + " row " + i + ": header load_id");
        }
    }

    /** With a batch size one below the page's row count, the producer gets one full batch and the last one of one record. */
    @Test
    @DisplayName("L3-07 records reach the producer in batches of the configured size, the last included")
    void recordsReachProducerInConfiguredBatches() throws Exception {
        List<OdpCallRecords.Call> calls = OdpCallRecords.calls(tableDir());
        int rows = OdpCallRecords.rows(calls).size();
        assertTrue(rows >= 3, "table " + TABLE + ": the recorded pages hold fewer than 3 rows, too few to split into batches");
        int batchSize = rows - 1;
        ReplayOdpDataProvider replay = new ReplayOdpDataProvider(calls);
        RecordingProducer[] recorder = new RecordingProducer[1];
        OdpReplayRig rig = OdpReplayRig.of(TABLE, replay.provider(), OdpReplayRig.recordedPackageSize(calls),
                producer -> (recorder[0] = RecordingProducer.around(producer)).proxy());
        rig.bindKafkaBatchSize(batchSize);

        rig.service().resetDelta();
        rig.service().loadBatches(OdpService.ExtractionMode.D);

        assertTrue(rig.service().getError().isEmpty(), "table " + TABLE + ": the load reports an error");
        assertEquals(List.of(batchSize, 1), recorder[0].batchSizes,
                "table " + TABLE + ": sizes of the batches sendBatch received, batch size " + batchSize);
        assertEquals(rows, rig.template().sent.size(), "table " + TABLE + ": records produced vs rows in the pages");
    }

    /** Only the recorded RESET is served: the reset must set the subscriber imports SAP saw from the product, and call nothing else. */
    @Test
    @DisplayName("L3-10 reset is called with the product's subscriber names")
    void resetUsesProductSubscriberNames() throws Exception {
        List<OdpCallRecords.Call> calls = OdpCallRecords.calls(tableDir()).stream()
                .filter(c -> c.function().equals(RESET)).toList();
        assertEquals(1, calls.size(), "table " + TABLE + ": recorded RESET calls");
        List<String> recordedImports = new ArrayList<>();
        calls.get(0).json().get("import").get("meta").forEach(m -> recordedImports.add(m.get("name").asText()));
        List<String> subscriber = List.of("I_SUBSCRIBER_TYPE", "I_SUBSCRIBER_NAME", "I_SUBSCRIBER_PROCESS");
        assertTrue(recordedImports.containsAll(subscriber),
                "table " + TABLE + ": the recorded RESET lacks a subscriber import, has " + recordedImports);
        ReplayOdpDataProvider replay = new ReplayOdpDataProvider(calls);
        OdpReplayRig rig = OdpReplayRig.of(TABLE, replay.provider(), OdpReplayRig.recordedPackageSize(calls));

        rig.service().resetDelta();

        assertEquals(List.of(RESET), replay.asked, "table " + TABLE + ": function modules the reset called");
        assertEquals(List.of(), replay.importMismatches.stream()
                        .filter(n -> subscriber.stream().anyMatch(s -> n.equals(RESET + "." + s))).toList(),
                "table " + TABLE + ": subscriber imports of the reset differing from the recorded ones");
        assertEquals(List.of(), replay.importMismatches,
                "table " + TABLE + ": imports of the reset differing from the recorded ones");
        assertEquals(0, rig.template().sent.size(), "table " + TABLE + ": records produced by a reset");
    }

    /**
     * The test of the test: the last non-flag cell of the first data row of the first page is served with a marker
     * appended (the first cells are ODQ_* columns, which the load skips), so the delta check must fail on that field and
     * name no value.
     */
    @Test
    @DisplayName("L3-16 a changed cell in a recorded page fails L3-02")
    void changedCellFailsFieldComparison() throws Exception {
        String table = SampleRecording.TABLE;
        Path dir = SampleRecording.dir();
        assertTrue(Files.isDirectory(dir), "no sample recording " + table);
        String[] changed = new String[2]; // field name, changed value
        AssertionFailedError failure = assertThrows(AssertionFailedError.class,
                () -> OdpReplayVerifier.verifyDelta(dir, null, f -> {
                    if (changed[0] == null && isDataPage(f)) {
                        String[] cell = appendToLastCellOfFirstRow(f);
                        changed[0] = cell[0];
                        changed[1] = cell[1];
                    }
                }),
                "table " + table + ": the delta check passed with a changed cell in a recorded page");

        assertTrue(changed[0] != null, "table " + table + ": no data page was served to change a cell");
        String message = String.valueOf(failure.getMessage());
        assertTrue(message.contains("table " + table), "the failure does not name table " + table);
        assertTrue(message.contains("field " + changed[0]), "the failure does not name the changed field " + changed[0]);
        assertFalse(message.contains(changed[1]), "the failure carries the changed value");
    }

    /**
     * Appends a marker to the VALUE of the last cell of the page's first data row that is not an SAP flag ({@code X}): a
     * flag reaches the record as a boolean, so a marker appended to it would not show. Returns the field name and new value.
     */
    private static String[] appendToLastCellOfFirstRow(JCoFunction f) {
        JCoTable data = f.getExportParameterList().getTable("ET_DATA_SET");
        data.setRow(0);
        JCoTable cells = data.getTable(0);
        int row = cells.getNumRows() - 1;
        for (; row >= 0; row--) {
            cells.setRow(row);
            String v = cells.getString("VALUE");
            if (v != null && !v.isBlank() && !v.trim().equals("X")) {
                break;
            }
        }
        assertTrue(row >= 0, "table " + TABLE + ": the first data row has no cell other than flags");
        String value = cells.getString("VALUE") + "Q";
        cells.setValue("VALUE", value);
        JCoTable projection = f.getTableParameterList().getTable("ET_PROJECTION");
        projection.setRow(cells.getInt("COLUMN") - 1);
        return new String[]{projection.getString("FIELDNAME").trim(), value.trim()};
    }

    private static boolean isDataPage(JCoFunction f) {
        return f.getName().equals(OdpCallRecords.FETCH)
                && !"X".equals(f.getExportParameterList().getString("E_NO_MORE_DATA"));
    }

    /**
     * Serves the cell of {@code field} in the page's first data row with one blank in front of its recorded value, and
     * returns that recorded value without trailing blanks (SAP's right-hand padding).
     */
    private static String prefixBlankToFirstRowCell(JCoFunction f, String field) {
        JCoTable projection = f.getTableParameterList().getTable("ET_PROJECTION");
        int column = -1;
        for (int i = 0; i < projection.getNumRows(); i++) {
            projection.setRow(i);
            if (projection.getString("FIELDNAME").trim().equals(field)) {
                column = i + 1;
            }
        }
        assertTrue(column > 0, "table " + TABLE + ": no " + field + " column in the projection");
        JCoTable data = f.getExportParameterList().getTable("ET_DATA_SET");
        data.setRow(0);
        JCoTable cells = data.getTable(0);
        for (int i = 0; i < cells.getNumRows(); i++) {
            cells.setRow(i);
            if (cells.getInt("COLUMN") == column) {
                String v = String.valueOf(cells.getString("VALUE")).stripTrailing();
                cells.setValue("VALUE", " " + v);
                return v;
            }
        }
        throw new AssertionFailedError("table " + TABLE + ": the first data row has no " + field + " cell");
    }

    /** Sets the ODQ_CHANGEMODE cell of the page's first data row to {@code D}, adding the cell if SAP left it out. */
    private static void markFirstRowDeleted(JCoFunction f) {
        JCoTable projection = f.getTableParameterList().getTable("ET_PROJECTION");
        int column = -1;
        for (int i = 0; i < projection.getNumRows(); i++) {
            projection.setRow(i);
            if (projection.getString("FIELDNAME").trim().equals("ODQ_CHANGEMODE")) {
                column = i + 1;
            }
        }
        assertTrue(column > 0, "table " + TABLE + ": no ODQ_CHANGEMODE column in the projection");
        JCoTable data = f.getExportParameterList().getTable("ET_DATA_SET");
        data.setRow(0);
        JCoTable cells = data.getTable(0);
        boolean found = false;
        for (int i = 0; i < cells.getNumRows(); i++) {
            cells.setRow(i);
            if (cells.getInt("COLUMN") == column) {
                cells.setValue("VALUE", "D");
                found = true;
            }
        }
        if (!found) {
            cells.appendRow();
            cells.setValue("COLUMN", column);
            cells.setValue("VALUE", "D");
        }
    }
}
