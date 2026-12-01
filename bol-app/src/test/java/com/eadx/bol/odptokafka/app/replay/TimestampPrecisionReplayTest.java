package com.eadx.bol.odptokafka.app.replay;

import com.eadx.bol.odptokafka.adapter.service.base.AbstractOdpService;
import com.eadx.bol.odptokafka.adapter.service.base.OdpService;
import org.apache.avro.LogicalType;
import org.apache.avro.Schema;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericDatumReader;
import org.apache.avro.generic.GenericRecord;
import org.apache.avro.io.BinaryEncoder;
import org.apache.avro.io.DecoderFactory;
import org.apache.avro.io.EncoderFactory;
import org.apache.avro.specific.SpecificDatumWriter;
import org.apache.avro.specific.SpecificRecord;
import org.apache.avro.specific.SpecificRecordBase;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;

import java.io.ByteArrayOutputStream;
import java.util.List;
import java.util.Map;

import static com.eadx.bol.odptokafka.app.replay.TypedShapeTable.KEY;
import static com.eadx.bol.odptokafka.app.replay.TypedShapeTable.TABLE;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Layer 3 SAP-side Replay of a SAP timestamp with seven fraction digits: the serialized Avro value holds epoch
 * milliseconds, the digits beyond the millisecond truncated, not rounded. The page is the sample recording's FETCH
 * rewritten to the fields of {@link TypedShapeTable}, the sample's own fields being text only.
 */
@ExtendWith(NativeJcoLibrary.class)
class TimestampPrecisionReplayTest {

    private static final String FIELD = TypedShapeTable.TIMESTAMP;
    /** The page value, the README's example of seven fraction digits. */
    private static final String CELL = "20240115083000.1239870";
    /** 2024-01-15T08:30:00.123Z in epoch milliseconds, as the README states it (not .124). */
    private static final long EXPECTED_MILLIS = 1705307400123L;

    @Test
    @DisplayName("L3-02 a SAP timestamp arrives with millisecond precision, the fraction truncated")
    void timestampArrivesWithMillisecondPrecision() throws Exception {
        List<OdpCallRecords.Call> calls = TypedShapeTable.calls(List.of(Map.of(KEY, "0001", FIELD, CELL)));

        ReplayOdpDataProvider replay = new ReplayOdpDataProvider(calls);
        CollectingKafkaTemplate template = new CollectingKafkaTemplate();
        AbstractOdpService<?, ?, ?> service = TypedShapeTable.service(replay.provider(), template,
                OdpReplayRig.recordedPackageSize(calls));
        service.resetDelta();
        service.loadBatches(OdpService.ExtractionMode.D);

        assertTrue(service.getError().isEmpty(), "table " + TABLE + ": the load reports an error");
        List<ProducerRecord<Object, Object>> sent = template.sent;
        assertEquals(1, sent.size(), "table " + TABLE + ": records produced vs rows in the page");

        String at = "table " + TABLE + " row 0 field " + FIELD;
        SpecificRecord value = (SpecificRecord) sent.get(0).value();
        Schema.Field f = value.getSchema().getField(FIELD);
        assertNotNull(f, at);
        LogicalType logical = AvroSchemas.nonNull(f.schema()).getLogicalType();
        assertEquals("timestamp-millis", logical == null ? null : logical.getName(), at + " logical type");

        ByteArrayOutputStream out = new ByteArrayOutputStream();
        BinaryEncoder encoder = EncoderFactory.get().binaryEncoder(out, null);
        new SpecificDatumWriter<SpecificRecord>(value.getSchema(), ((SpecificRecordBase) value).getSpecificData())
                .write(value, encoder);
        encoder.flush();
        GenericRecord back = new GenericDatumReader<GenericRecord>(value.getSchema(), value.getSchema(),
                new GenericData()).read(null, DecoderFactory.get().binaryDecoder(out.toByteArray(), null));

        assertEquals(EXPECTED_MILLIS, back.get(FIELD), at + " epoch milliseconds");
    }
}
