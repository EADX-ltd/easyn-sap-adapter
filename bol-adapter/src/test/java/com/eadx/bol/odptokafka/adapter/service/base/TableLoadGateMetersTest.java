package com.eadx.bol.odptokafka.adapter.service.base;

import com.eadx.bol.odptokafka.adapter.GlobalMeterRegistry;
import com.eadx.bol.odptokafka.adapter.service.base.OdpService.ExtractionMode;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Timer;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import java.time.Duration;
import java.util.OptionalLong;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;

/**
 * Pins that each run of a table load through {@link TableLoadGate}, a queued delta wrapper's run and a
 * {@code tryLoad} run alike, records the load meters of the global {@link LoadMeters} exactly once. The load body
 * stands in for SAP and Kafka and returns a fixed row count; the meters are read from a fresh registry joined to
 * Micrometer's global registry, so the timers and counters of each test start at zero.
 */
class TableLoadGateMetersTest {

    @RegisterExtension
    final GlobalMeterRegistry meters = new GlobalMeterRegistry();

    private final TableLoadGate<Object, Object, Object> gate = new TableLoadGate<>();

    @Test
    @DisplayName("a queued delta wrapper records the load meters of its run once")
    void queuedDeltaWrapperRecordsLoadMetersOnce() {
        gate.addLoadWrapper(load -> load.load(ExtractionMode.D));

        long rows = gate.load(ExtractionMode.D, null, "GATE_WRAPPER", mode -> 3L, Duration.ofSeconds(5));

        assertEquals(3L, rows, "rows of one wrapper run of table GATE_WRAPPER");
        assertEquals(1L, durationSamples("GATE_WRAPPER"),
                "bol.load.duration table=GATE_WRAPPER mode=DELTA samples for one wrapper run");
        Timer success = meters.registry().find("bol.load.duration")
                .tags("table", "GATE_WRAPPER", "mode", "DELTA", "outcome", "success").timer();
        assertNotNull(success, "bol.load.duration table=GATE_WRAPPER mode=DELTA outcome=success: meter expected");
        assertEquals(1L, success.count(),
                "bol.load.duration table=GATE_WRAPPER mode=DELTA outcome=success samples for one wrapper run");
        assertEquals(3.0, rowsCount("GATE_WRAPPER"),
                "bol.load.rows table=GATE_WRAPPER mode=DELTA after one wrapper run");
    }

    @Test
    @DisplayName("a tryLoad run records the load meters of its run once")
    void tryLoadRecordsLoadMetersOnce() {
        OptionalLong rows = gate.tryLoad(ExtractionMode.D, "GATE_TRY", mode -> 2L);

        assertEquals(OptionalLong.of(2L), rows, "rows of one tryLoad run of table GATE_TRY");
        assertEquals(1L, durationSamples("GATE_TRY"),
                "bol.load.duration table=GATE_TRY mode=DELTA samples for one tryLoad run");
        assertEquals(2.0, rowsCount("GATE_TRY"), "bol.load.rows table=GATE_TRY mode=DELTA after one tryLoad run");
    }

    private long durationSamples(String table) {
        return meters.registry().find("bol.load.duration").tags("table", table, "mode", "DELTA").timers().stream()
                .mapToLong(Timer::count).sum();
    }

    private double rowsCount(String table) {
        Counter rows = meters.registry().find("bol.load.rows").tags("table", table, "mode", "DELTA").counter();
        assertNotNull(rows, "bol.load.rows table=" + table + " mode=DELTA: meter expected");
        return rows.count();
    }
}
