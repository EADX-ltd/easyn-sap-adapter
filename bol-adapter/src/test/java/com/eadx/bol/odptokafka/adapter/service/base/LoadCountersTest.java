package com.eadx.bol.odptokafka.adapter.service.base;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Pins {@link LoadCounters}: the record counter accumulates the finished loads, the snapshot count is set apart from
 * it, and a reset starts a new reporting window.
 */
class LoadCountersTest {

    @Test
    @DisplayName("a new counter reads 0 and no snapshot")
    void newCounterReadsZeroAndNoSnapshot() {
        LoadCounters counters = new LoadCounters();

        assertThat(counters.count()).as("count of a new counter").isZero();
        assertThat(counters.snapshotCount()).as("snapshot count of a new counter").isNull();
    }

    @Test
    @DisplayName("add accumulates records")
    void addAccumulatesRecords() {
        LoadCounters counters = new LoadCounters();

        counters.add(3);
        counters.add(4);

        assertThat(counters.count()).as("count after adding 3 and 4").isEqualTo(7L);
    }

    @Test
    @DisplayName("setSnapshotCount keeps the counter")
    void setSnapshotCountKeepsTheCounter() {
        LoadCounters counters = new LoadCounters();
        counters.add(5);

        counters.setSnapshotCount(42L);

        assertThat(counters.snapshotCount()).as("snapshot count after set").isEqualTo(42L);
        assertThat(counters.count()).as("count after setting the snapshot count").isEqualTo(5L);
    }

    @Test
    @DisplayName("reset clears count and snapshot")
    void resetClearsCountAndSnapshot() {
        LoadCounters counters = new LoadCounters();
        counters.add(9);
        counters.setSnapshotCount(11L);

        counters.reset();

        assertThat(counters.count()).as("count after reset").isZero();
        assertThat(counters.snapshotCount()).as("snapshot count after reset").isNull();
    }
}
