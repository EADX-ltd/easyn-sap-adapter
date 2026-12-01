package com.eadx.bol.odptokafka.adapter.service.base;

import com.eadx.bol.odptokafka.adapter.service.base.OdpService.ExtractionMode;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;

/**
 * Pins the {@code bol.load.rows} series of {@link LoadMeters}: it exists from the first load that ends without an
 * exception, at count 0 when that load sent no rows.
 */
class LoadMetersTest {

    @Test
    @DisplayName("a successful load with 0 rows registers bol.load.rows with count 0")
    void emptySuccessfulLoad_registersRowsCounterAtZero() {
        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        LoadMeters meters = new LoadMeters(registry, Clock.fixed(Instant.parse("2026-01-01T00:00:00Z"), ZoneOffset.UTC));

        try (LoadMeters.Handle handle = meters.start("MCHB", ExtractionMode.F)) {
            handle.success(0);
        }

        Counter rows = registry.find("bol.load.rows").tags("table", "MCHB", "mode", "FULL").counter();
        assertNotNull(rows, "bol.load.rows table=MCHB mode=FULL: meter expected");
        assertEquals(0.0, rows.count(), "bol.load.rows table=MCHB mode=FULL: count");
    }
}
