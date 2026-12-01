package com.eadx.bol.odptokafka.app.replay;

import com.eadx.bol.odptokafka.adapter.service.base.AbstractOdpService;
import com.eadx.bol.odptokafka.adapter.service.base.OdpService;
import org.apache.avro.LogicalType;
import org.apache.avro.Schema;
import org.apache.avro.specific.SpecificRecord;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;

import java.time.LocalDate;
import java.util.List;
import java.util.Map;

import static com.eadx.bol.odptokafka.app.replay.TypedShapeTable.DATE;
import static com.eadx.bol.odptokafka.app.replay.TypedShapeTable.DECIMAL;
import static com.eadx.bol.odptokafka.app.replay.TypedShapeTable.KEY;
import static com.eadx.bol.odptokafka.app.replay.TypedShapeTable.TABLE;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Layer 3 SAP-side Replay of cells the ODP page omits as SAP initial values: an absent decimal and an absent date
 * arrive as null in the produced record, not as a defaulted zero. The page is the sample recording's FETCH rewritten
 * to the fields of {@link TypedShapeTable}, the sample's own fields being text only.
 */
@ExtendWith(NativeJcoLibrary.class)
class InitialValueReplayTest {

    /** A decimal and a date as SAP sends them, and their values as the README states them. */
    private static final String AMOUNT_CELL = "12.50";
    private static final double AMOUNT = 12.5;
    private static final String DATE_CELL = "20240115";
    private static final LocalDate CLEARING_DATE = LocalDate.of(2024, 1, 15);

    @Test
    @DisplayName("L3-02 a SAP initial value omitted from the page arrives as null")
    void omittedInitialValueArrivesAsNull() throws Exception {
        // row 0 carries both cells, row 1 omits both: SAP's initial values (README, SAP initial values)
        List<OdpCallRecords.Call> calls = TypedShapeTable.calls(List.of(
                Map.of(KEY, "0001", DECIMAL, AMOUNT_CELL, DATE, DATE_CELL),
                Map.of(KEY, "0002")));

        ReplayOdpDataProvider replay = new ReplayOdpDataProvider(calls);
        CollectingKafkaTemplate template = new CollectingKafkaTemplate();
        AbstractOdpService<?, ?, ?> service = TypedShapeTable.service(replay.provider(), template,
                OdpReplayRig.recordedPackageSize(calls));
        service.resetDelta();
        service.loadBatches(OdpService.ExtractionMode.D);

        assertTrue(service.getError().isEmpty(), "table " + TABLE + ": the load reports an error");
        List<ProducerRecord<Object, Object>> sent = template.sent;
        assertEquals(2, sent.size(), "table " + TABLE + ": records produced vs rows in the page");

        SpecificRecord present = (SpecificRecord) sent.get(0).value();
        assertEquals(AMOUNT, present.get(field(present, 0, DECIMAL).pos()), "table " + TABLE + " row 0 field " + DECIMAL);
        assertEquals(CLEARING_DATE, present.get(field(present, 0, DATE).pos()), "table " + TABLE + " row 0 field " + DATE);

        SpecificRecord absent = (SpecificRecord) sent.get(1).value();
        assertAbsentArrivesAsNull(absent, 1, DECIMAL, Schema.Type.DOUBLE, null);
        assertAbsentArrivesAsNull(absent, 1, DATE, Schema.Type.INT, "date");
    }

    private static Schema.Field field(SpecificRecord value, int i, String field) {
        Schema.Field f = value.getSchema().getField(field);
        assertNotNull(f, "table " + TABLE + " row " + i + " field " + field);
        return f;
    }

    private static void assertAbsentArrivesAsNull(SpecificRecord value, int i, String field, Schema.Type type,
                                                  String logicalType) {
        String at = "table " + TABLE + " row " + i + " field " + field;
        Schema.Field f = field(value, i, field);
        Schema branch = AvroSchemas.nonNull(f.schema());
        assertEquals(type, branch.getType(), at + " Avro type");
        LogicalType logical = branch.getLogicalType();
        assertEquals(logicalType, logical == null ? null : logical.getName(), at + " logical type");
        assertNull(value.get(f.pos()), at);
    }
}
