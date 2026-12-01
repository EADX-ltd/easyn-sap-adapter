package com.eadx.bol.odptokafka.adapter.service.base;

import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

/**
 * The load counters of one table service: the records sent since the last reset and the new record count of
 * the latest replacing load that turned READY. Thread-safe.
 */
public final class LoadCounters {

    private final AtomicLong counter = new AtomicLong(0);
    private final AtomicReference<Long> snapshotCount = new AtomicReference<>();

    /**
     * The records sent since the last {@link #reset()}.
     *
     * @return the record count, 0 after a reset
     */
    public Long count() {
        return counter.get();
    }

    /**
     * The new record count of the latest replacing load that turned READY since the last reset.
     *
     * @return the snapshot count, or {@code null} when none was stored
     */
    public Long snapshotCount() {
        return snapshotCount.get();
    }

    /**
     * Stores the new record count of a replacing load that turned READY; the counter stays as it is.
     *
     * @param count the snapshot count
     */
    public void setSnapshotCount(Long count) {
        snapshotCount.set(count);
    }

    /** Starts a new reporting window: the counter goes to 0 and the snapshot count to null. */
    public void reset() {
        counter.set(0L);
        snapshotCount.set(null);
    }

    /** Adds the records of one finished load. */
    void add(long records) {
        counter.addAndGet(records);
    }
}
