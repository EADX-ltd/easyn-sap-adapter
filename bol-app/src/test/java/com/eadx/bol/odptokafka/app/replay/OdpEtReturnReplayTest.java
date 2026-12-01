package com.eadx.bol.odptokafka.app.replay;

import com.eadx.bol.odptokafka.common.exception.BolRuntimeException;
import com.eadx.bol.odptokafka.adapter.service.base.OdpLoadException;
import com.eadx.bol.odptokafka.adapter.service.base.OdpService;
import com.eadx.bol.odptokafka.app.replay.EtReturnRows.SapMessage;
import com.sap.conn.jco.JCoContext;
import com.sap.conn.jco.JCoException;
import com.sap.conn.jco.JCoTable;
import org.apache.avro.Schema;
import org.apache.avro.specific.SpecificRecord;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.MockedStatic;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static com.eadx.bol.odptokafka.app.replay.EtReturnRows.errorRows;
import static com.eadx.bol.odptokafka.app.replay.EtReturnRows.etReturn;
import static com.eadx.bol.odptokafka.app.replay.EtReturnRows.first;
import static com.eadx.bol.odptokafka.app.replay.EtReturnRows.withEtReturnRows;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.CALLS_REAL_METHODS;
import static org.mockito.Mockito.mockStatic;

/**
 * The {@code ET_RETURN} check of the ODP calls, replayed over the sample recording and in-memory variants of it that
 * carry stated {@code ET_RETURN} rows: which SAP message rows fail a call and which are only logged, and how a FETCH
 * page is mapped when SAP sends an unexpected cell.
 */
@ExtendWith(NativeJcoLibrary.class)
class OdpEtReturnReplayTest {

    private static final String CLOSE = "RODPS_REPL_ODP_CLOSE";
    private static final String RESET = "RODPS_REPL_ODP_RESET";
    private static final String OPEN = "RODPS_REPL_ODP_OPEN";

    @Test
    @DisplayName("a RESET ET_RETURN E row fails the reset with SAP's message")
    void resetErrorRowFailsTheReset() throws Exception {
        String table = SampleRecording.TABLE;
        List<OdpCallRecords.Call> calls = withEtReturnRows(SampleRecording.calls(), RESET,
                new SapMessage("W", "ZT01", "003", "stated reset warning"),
                new SapMessage("E", "ZT01", "001", "stated reset failure"));
        List<SapMessage> rows = etReturn(first(calls, RESET, table));
        List<SapMessage> errors = rows.stream()
                .filter(m -> "E".equalsIgnoreCase(m.type()) || "A".equalsIgnoreCase(m.type())).toList();
        assertFalse(errors.isEmpty(), "table " + table + " " + RESET + " ET_RETURN has no E or A row");

        OdpReplayRig rig = OdpReplayRig.of(table, new ReplayOdpDataProvider(calls).provider(),
                OdpReplayRig.recordedPackageSize(calls));
        BolRuntimeException error = assertThrows(BolRuntimeException.class, () -> rig.service().resetDelta());

        String message = error.getMessage();
        assertNotNull(message, "table " + table + " RESET error has no message");
        for (SapMessage m : rows) {
            if (!m.message().isEmpty()) {
                assertTrue(message.contains(m.message()), "table " + table + " RESET ET_RETURN field MESSAGE missing from the error");
            }
        }
        SapMessage firstError = errors.get(0);
        assertEquals(firstError.id(), error.getGroup(), "table " + table + " RESET ET_RETURN field ID is not the error's group");
        assertEquals(firstError.number(), error.getKey(), "table " + table + " RESET ET_RETURN field NUMBER is not the error's key");
        assertTrue(message.contains("group " + firstError.id()), "table " + table + " RESET ET_RETURN field ID missing from the error");
        assertTrue(message.contains("key " + firstError.number()), "table " + table + " RESET ET_RETURN field NUMBER missing from the error");
    }

    @Test
    @DisplayName("an OPEN ET_RETURN E row fails the load before any FETCH")
    void openErrorRowFailsTheLoadBeforeAnyFetch() throws Exception {
        String table = SampleRecording.TABLE;
        List<OdpCallRecords.Call> calls = withEtReturnRows(
                withEtReturnRows(SampleRecording.calls(), OPEN, new SapMessage("E", "ZT01", "004", "stated open failure")),
                OdpCallRecords.FETCH, new SapMessage("E", "ZT01", "005", "stated fetch failure"));
        List<SapMessage> openErrors = errorRows(first(calls, OPEN, table));
        assertFalse(openErrors.isEmpty(), "table " + table + " " + OPEN + " ET_RETURN has no E or A row");
        List<SapMessage> fetchErrors = errorRows(first(calls, OdpCallRecords.FETCH, table));
        assertFalse(fetchErrors.isEmpty(), "table " + table + " " + OdpCallRecords.FETCH + " ET_RETURN has no E or A row");

        ReplayOdpDataProvider replay = new ReplayOdpDataProvider(calls);
        OdpReplayRig rig = OdpReplayRig.of(table, replay.provider(), OdpReplayRig.recordedPackageSize(calls));
        rig.service().resetDelta();
        OdpLoadException thrown = assertThrows(OdpLoadException.class,
                () -> rig.service().loadBatches(OdpService.ExtractionMode.D),
                "table " + table + ": the load returns a count after an OPEN ET_RETURN error");

        assertTrue(replay.asked.stream().noneMatch(a -> a.startsWith(OdpCallRecords.FETCH)),
                "table " + table + ": the load asked " + OdpCallRecords.FETCH + " after a failed OPEN");
        assertTrue(replay.asked.stream().noneMatch(a -> a.startsWith(CLOSE)),
                "table " + table + ": the load asked " + CLOSE + " after a failed OPEN");
        assertTrue(rig.template().sent.isEmpty(), "table " + table + ": the load produced records");
        assertNotNull(thrown.getCause(), "table " + table + ": the load failure carries no cause");
        String cause = thrown.getCause().getMessage();
        assertNotNull(cause, "table " + table + ": the load failure's cause has no message");
        String error = rig.service().getError().orElse(null);
        assertNotNull(error, "table " + table + ": the load reports no error");
        for (SapMessage m : openErrors) {
            assertTrue(cause.contains(m.message()), "table " + table + " OPEN ET_RETURN field MESSAGE missing from the load failure's cause");
            assertTrue(error.contains(m.message()), "table " + table + " OPEN ET_RETURN field MESSAGE missing from the error");
        }
        SapMessage firstError = openErrors.get(0);
        assertTrue(error.contains("group " + firstError.id()), "table " + table + " OPEN ET_RETURN field ID missing from the error");
        assertTrue(error.contains("key " + firstError.number()), "table " + table + " OPEN ET_RETURN field NUMBER missing from the error");
        for (SapMessage m : fetchErrors) {
            assertFalse(error.contains(m.message()), "table " + table + " FETCH ET_RETURN field MESSAGE in the error of a failed OPEN");
        }
    }

    @Test
    @DisplayName("an A row in FETCH ET_RETURN fails the load")
    void abortRowInFetchFailsTheLoad() throws Exception {
        String table = SampleRecording.TABLE;
        List<OdpCallRecords.Call> all = SampleRecording.calls();
        OdpCallRecords.Call fetch = first(all, OdpCallRecords.FETCH, table);
        List<OdpCallRecords.Call> calls = new ArrayList<>(all.subList(0, all.indexOf(fetch) + 1));
        calls.add(first(all, CLOSE, table));

        ReplayOdpDataProvider replay = new ReplayOdpDataProvider(calls);
        boolean[] injected = {false};
        replay.afterFill = f -> {
            if (f.getName().equals(OdpCallRecords.FETCH) && !injected[0]) {
                JCoTable ret = f.getTableParameterList().getTable("ET_RETURN");
                ret.appendRow();
                ret.setValue("TYPE", "A");
                ret.setValue("ID", "ZT01");
                ret.setValue("NUMBER", "002");
                ret.setValue("MESSAGE", "stated abort");
                injected[0] = true;
            }
        };
        OdpReplayRig rig = OdpReplayRig.of(table, replay.provider(), OdpReplayRig.recordedPackageSize(all));
        rig.service().resetDelta();
        OdpLoadException thrown = assertThrows(OdpLoadException.class,
                () -> rig.service().loadBatches(OdpService.ExtractionMode.D),
                "table " + table + ": the load returns a count after an A row in FETCH ET_RETURN");

        assertTrue(injected[0], "table " + table + ": no FETCH was served");
        assertNotNull(thrown.getCause(), "table " + table + ": the load failure carries no cause");
        assertTrue(String.valueOf(thrown.getCause().getMessage()).contains("stated abort"),
                "table " + table + " FETCH ET_RETURN field MESSAGE missing from the load failure's cause");
        assertTrue(rig.template().sent.isEmpty(), "table " + table + ": the load produced records");
        String error = rig.service().getError().orElse(null);
        assertNotNull(error, "table " + table + ": the load reports no error");
        assertTrue(error.contains("stated abort"), "table " + table + " FETCH ET_RETURN field MESSAGE missing from the error");
        assertTrue(error.contains("group ZT01"), "table " + table + " FETCH ET_RETURN field ID missing from the error");
        assertTrue(error.contains("key 002"), "table " + table + " FETCH ET_RETURN field NUMBER missing from the error");
    }

    @Test
    @DisplayName("a blank ET_RETURN row in FETCH does not fail the load")
    void blankRowInFetchDoesNotFailTheLoad() throws Exception {
        String table = SampleRecording.TABLE;
        List<OdpCallRecords.Call> all = SampleRecording.calls();

        ReplayOdpDataProvider replay = new ReplayOdpDataProvider(all);
        int[] injected = {0};
        replay.afterFill = f -> {
            if (f.getName().equals(OdpCallRecords.FETCH)) {
                JCoTable ret = f.getTableParameterList().getTable("ET_RETURN");
                ret.appendRow();
                ret.setValue("TYPE", " ");
                ret.setValue("ID", "");
                ret.setValue("NUMBER", "");
                ret.setValue("MESSAGE", "");
                injected[0]++;
            }
        };
        OdpReplayRig rig = OdpReplayRig.of(table, replay.provider(), OdpReplayRig.recordedPackageSize(all));
        rig.service().resetDelta();
        long returned = rig.service().loadBatches(OdpService.ExtractionMode.D);

        assertTrue(injected[0] > 0, "table " + table + ": no FETCH was served");
        assertTrue(rig.service().getError().isEmpty(),
                "table " + table + ": a FETCH ET_RETURN row with blank fields TYPE and MESSAGE fails the load");
        assertEquals(OdpCallRecords.rows(all).size(), returned,
                "table " + table + ": count returned by loadBatches vs rows in the FETCH pages");
    }

    @Test
    @DisplayName("a COLUMN past the field list leaves every mapped field unchanged")
    void columnPastFieldListLeavesMappedFieldsUnchanged() throws Exception {
        String table = SampleRecording.TABLE;
        List<OdpCallRecords.Call> all = SampleRecording.calls();
        List<Map<String, String>> rows = OdpCallRecords.rows(all);
        assertFalse(rows.isEmpty(), "table " + table + ": the recorded FETCH pages hold no row");

        ReplayOdpDataProvider replay = new ReplayOdpDataProvider(all);
        boolean[] injected = {false};
        replay.afterFill = f -> {
            if (!f.getName().equals(OdpCallRecords.FETCH) || injected[0]) {
                return;
            }
            JCoTable data = f.getExportParameterList().getTable("ET_DATA_SET");
            if (data.getNumRows() == 0) {
                return;
            }
            int fieldCount = f.getTableParameterList().getTable("ET_PROJECTION").getNumRows();
            data.setRow(0);
            JCoTable cells = data.getTable(0);
            cells.appendRow();
            cells.setValue("COLUMN", fieldCount + 1);
            cells.setValue("VALUE", "stated stray");
            injected[0] = true;
        };
        OdpReplayRig rig = OdpReplayRig.of(table, replay.provider(), OdpReplayRig.recordedPackageSize(all));
        rig.service().resetDelta();
        long returned = rig.service().loadBatches(OdpService.ExtractionMode.D);

        assertTrue(injected[0], "table " + table + ": no FETCH page with data was served");
        assertTrue(rig.service().getError().isEmpty(),
                "table " + table + ": a FETCH ET_DATA_SET cell with COLUMN past ET_PROJECTION fails the load");
        assertEquals(rows.size(), returned,
                "table " + table + ": count returned by loadBatches vs rows in the FETCH pages");
        List<ProducerRecord<Object, Object>> sent = rig.template().sent;
        assertFalse(sent.isEmpty(), "table " + table + ": the load produced no record");
        SpecificRecord first = (SpecificRecord) sent.get(0).value();
        List<String> diffs = new ArrayList<>();
        int compared = OdpReplayVerifier.compareFields(first, rows.get(0), diffs, "table " + table + " row 0");
        assertTrue(compared > 0, "table " + table + " row 0: no field compared");
        assertTrue(diffs.isEmpty(), () -> "first record differs from the recorded page: " + String.join("; ", diffs));
        for (Schema.Field field : first.getSchema().getFields()) {
            Object v = first.get(field.pos());
            assertFalse(v != null && v.toString().contains("stated stray"),
                    "table " + table + " row 0 field " + field.name() + " holds the cell with COLUMN past ET_PROJECTION");
        }
    }

    @Test
    @DisplayName("a failing JCoContext.end keeps the load's count")
    void failingContextEndKeepsTheLoadsCount() throws Exception {
        String table = SampleRecording.TABLE;
        List<OdpCallRecords.Call> all = SampleRecording.calls();

        ReplayOdpDataProvider replay = new ReplayOdpDataProvider(all);
        OdpReplayRig rig = OdpReplayRig.of(table, replay.provider(), OdpReplayRig.recordedPackageSize(all));
        long returned;
        try (MockedStatic<JCoContext> ctx = mockStatic(JCoContext.class, CALLS_REAL_METHODS)) {
            ctx.when(() -> JCoContext.end(any()))
                    .thenThrow(new JCoException(JCoException.JCO_ERROR_SYSTEM_FAILURE, "stated end failure"));
            rig.service().resetDelta();
            returned = rig.service().loadBatches(OdpService.ExtractionMode.D);
            ctx.verify(() -> JCoContext.end(any()));
        }

        assertTrue(rig.service().getError().isEmpty(), "table " + table + ": a failing JCoContext.end fails the load");
        assertEquals(OdpCallRecords.rows(all).size(), returned,
                "table " + table + ": count returned by loadBatches vs rows in the FETCH pages");
    }
}
