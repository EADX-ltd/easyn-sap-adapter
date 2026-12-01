package com.eadx.bol.odptokafka.adapter.service.base;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

/**
 * The four counter methods of {@link OdpService} read and write the service's {@link LoadCounters}: the counter holds
 * what the loads added, setting the snapshot count keeps the counter, and a reset starts a new reporting window. Run
 * on {@link FakeOdpService}, whose counter methods are the interface's defaults.
 */
class OdpServiceCountersTest {

    @Test
    @DisplayName("the counter methods of a table service read and write its load counters")
    void counterMethodsUseLoadCounters() {
        FakeOdpService<String, Object, Object> service = FakeOdpService.named("SAMPLE_TABLE");
        service.loadCounters().add(3);

        assertEquals(3L, service.getCounter(), "counter after a load added 3 records");
        assertNull(service.getSnapshotCount(), "snapshot count before any replacing load");

        service.setSnapshotCount(7L);
        assertEquals(7L, service.getSnapshotCount(), "snapshot count after it was set to 7");
        assertEquals(3L, service.getCounter(), "counter after the snapshot count was set");

        service.resetCounter();
        assertEquals(0L, service.getCounter(), "counter after the reset");
        assertNull(service.getSnapshotCount(), "snapshot count after the reset");
    }
}
