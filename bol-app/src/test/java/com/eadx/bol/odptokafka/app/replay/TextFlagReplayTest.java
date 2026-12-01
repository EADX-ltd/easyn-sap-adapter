package com.eadx.bol.odptokafka.app.replay;

import com.eadx.bol.odptokafka.adapter.service.base.AbstractOdpService;
import com.eadx.bol.odptokafka.adapter.service.base.OdpService;
import org.apache.avro.Schema;
import org.apache.avro.specific.SpecificRecord;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;

import java.util.List;
import java.util.Map;

import static com.eadx.bol.odptokafka.app.replay.TypedShapeTable.KEY;
import static com.eadx.bol.odptokafka.app.replay.TypedShapeTable.TABLE;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Layer 3 SAP-side Replay of a SAP flag that carries a value other than X or blank on the wire and is therefore
 * typed as text: the record carries the page value as a string, not a boolean. The page is the sample recording's
 * FETCH rewritten to the fields of {@link TypedShapeTable}, whose flag field is typed as text.
 */
@ExtendWith(NativeJcoLibrary.class)
class TextFlagReplayTest {

    private static final String FIELD = TypedShapeTable.TEXT_FLAG;
    /** A flag value other than X or blank (README, SAP flags), and X, which a text flag keeps as text. */
    private static final List<String> CELLS = List.of("A", "X");

    @Test
    @DisplayName("L3-02 a flag typed as text replays its page value")
    void textFlagReplaysPageValue() throws Exception {
        List<OdpCallRecords.Call> calls = TypedShapeTable.calls(List.of(
                Map.of(KEY, "0001", FIELD, CELLS.get(0)),
                Map.of(KEY, "0002", FIELD, CELLS.get(1))));
        ReplayOdpDataProvider replay = new ReplayOdpDataProvider(calls);
        CollectingKafkaTemplate template = new CollectingKafkaTemplate();
        AbstractOdpService<?, ?, ?> service = TypedShapeTable.service(replay.provider(), template,
                OdpReplayRig.recordedPackageSize(calls));

        service.resetDelta();
        service.loadBatches(OdpService.ExtractionMode.D);

        assertTrue(service.getError().isEmpty(), "table " + TABLE + ": the load reports an error");
        List<ProducerRecord<Object, Object>> sent = template.sent;
        assertEquals(CELLS.size(), sent.size(), "table " + TABLE + ": records produced vs rows in the page");
        for (int i = 0; i < CELLS.size(); i++) {
            String at = "table " + TABLE + " row " + i + " field " + FIELD;
            SpecificRecord value = (SpecificRecord) sent.get(i).value();
            Schema.Field f = value.getSchema().getField(FIELD);
            assertNotNull(f, at);
            assertTrue(OdpReplayVerifier.isString(f.schema()), at + " schema type");
            Object actual = value.get(f.pos());
            assertEquals(CELLS.get(i), actual == null ? null : actual.toString(), at);
        }
    }
}
