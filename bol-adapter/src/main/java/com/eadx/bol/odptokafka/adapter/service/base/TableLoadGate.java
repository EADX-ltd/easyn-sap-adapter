package com.eadx.bol.odptokafka.adapter.service.base;

import com.eadx.bol.odptokafka.adapter.service.base.OdpService.ExtractionMode;
import com.eadx.bol.odptokafka.adapter.service.base.OdpService.LockedLoad;
import com.eadx.bol.odptokafka.adapter.service.base.OdpService.OdpLoadWrapper;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.OptionalLong;
import java.util.Queue;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.LongSupplier;

/**
 * The table lock of one table service and what runs under it: a load waits a bounded time for the lock and is refused
 * after it, or is skipped when the lock is held, a reset runs only when the lock is free, and the load id of the
 * running load is set under the lock and the previous one restored when the load ends. The table and load id are in
 * the SLF4J MDC ({@link LoadMdc}) for the whole of a load, the wait for the lock included. A delta load runs the next
 * queued load wrapper, if any; a full load ignores the queue. The load body is handed in per call, so the gate holds
 * no reference to the service. Every run of the body records the table's {@code bol.load.*} meters
 * ({@link LoadMeters}).
 *
 * @param <KEY>  the Kafka key type of the table
 * @param <DTO>  the table's DTO type
 * @param <AVRO> the table's Avro record type
 */
final class TableLoadGate<KEY, DTO, AVRO> {

    private static final Logger LOG = LoggerFactory.getLogger(TableLoadGate.class);
    // one instance per JVM, so the in-progress and last-success gauges of a table are shared by its loads
    private static final LoadMeters LOAD_METERS = LoadMeters.global();

    private final ReentrantLock lock = new ReentrantLock();
    private final Queue<OdpLoadWrapper<KEY, DTO, AVRO>> loadWrappers = new ConcurrentLinkedQueue<>();
    private final AtomicReference<Long> currentLoadId = new AtomicReference<>();

    /**
     * Waits at most {@code wait} for the table lock, then runs the load body under it with {@code loadId} as the current
     * load id. The thread that holds the lock is not interrupted. One INFO line names mode, table and load id once
     * the lock is held, and one more with the row count when the body returns; a failed body is reported by the caller
     * that handles the thrown failure.
     *
     * @throws TableLockedException            when the lock is not free within {@code wait}; one WARN names the table
     *                                         and the wait
     * @throws TableLockInterruptedException when the wait is interrupted; the interrupt flag is restored and one WARN
     *                                         names the table
     */
    long load(ExtractionMode mode, Long loadId, String tableName, LockedLoad body, Duration wait) {
        // the MDC covers the wait for the lock and its release, so the lock lines carry the table too
        try (LoadMdc.Scope ignored = LoadMdc.open(tableName, loadId)) {
            if (!acquireWithin(tableName, wait)) {
                LOG.warn("Load of table {} refused: its table lock is not free after {}", tableName, wait);
                throw new TableLockedException(tableName);
            }
            return underLock(tableName, () -> {
                LOG.info("Load {} of table {} with load id {} started", mode, tableName, loadId);
                long rows = loadLocked(mode, loadId, tableName, body);
                LOG.info("Load {} of table {} with load id {} ended: {} rows", mode, tableName, loadId, rows);
                return rows;
            });
        }
    }

    /** Runs the load body under the table lock without a load id, or returns empty when another load holds it. */
    OptionalLong tryLoad(ExtractionMode mode, String tableName, LockedLoad body) {
        try (LoadMdc.Scope ignored = LoadMdc.open(tableName, null)) {
            if (!lock.tryLock()) {
                LOG.debug("Load of {} skipped: another load holds the table lock", tableName);
                return OptionalLong.empty();
            }
            return OptionalLong.of(underLock(tableName, () -> loadLocked(mode, null, tableName, body)));
        }
    }

    /**
     * Runs the action under the table lock, taken without waiting. The lock is reentrant, so a queued load wrapper,
     * which already holds it on this thread, runs the action directly.
     *
     * @throws TableLockedException while a load of the table holds the lock on another thread; the action does not run
     */
    void runIfFree(String tableName, Runnable action) {
        if (!lock.tryLock()) {
            throw new TableLockedException(tableName);
        }
        try {
            action.run();
        } finally {
            lock.unlock();
        }
    }

    /** Queues a wrapper that the next delta load runs under the lock. */
    void addLoadWrapper(OdpLoadWrapper<KEY, DTO, AVRO> loadWrapper) {
        loadWrappers.offer(loadWrapper);
    }

    /** The table lock. */
    ReentrantLock lock() {
        return lock;
    }

    /** The load id of the load that holds the lock, or {@code null} when none runs or it has no id. */
    Long currentLoadId() {
        return currentLoadId.get();
    }

    /** Whether the current thread holds the table lock. */
    boolean heldByCurrentThread() {
        return lock.isHeldByCurrentThread();
    }

    private boolean acquireWithin(String tableName, Duration wait) {
        try {
            return lock.tryLock(wait.toMillis(), TimeUnit.MILLISECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            LOG.warn("Load of table {} interrupted while waiting for the table lock", tableName);
            throw new TableLockInterruptedException(tableName, e);
        }
    }

    /** Runs the body on a lock this thread already holds, logs the acquired and released lines and releases the lock. */
    private long underLock(String tableName, LongSupplier body) {
        try {
            LOG.debug("Lock acquired by thread {} for table {}", Thread.currentThread().getName(), tableName);
            return body.getAsLong();
        } finally {
            lock.unlock();
            LOG.debug("Lock released by thread {}", Thread.currentThread().getName());
        }
    }

    private long loadLocked(ExtractionMode mode, Long loadId, String tableName, LockedLoad body) {
        // every run of the body, a queued wrapper's included, records its load meters once
        LockedLoad metered = runMode -> metered(tableName, runMode, body);
        Long previousLoadId = currentLoadId.getAndSet(loadId);
        try {
            if (mode == ExtractionMode.D) {
                OdpLoadWrapper<KEY, DTO, AVRO> wrapper = loadWrappers.poll();
                return wrapper != null ? wrapper.execute(metered) : metered.load(mode);
            }
            // For full loads (F), ignore the wrapper queue
            return metered.load(mode);
        } finally {
            currentLoadId.set(previousLoadId);
        }
    }

    /**
     * Runs the load body once and records its {@code bol.load.*} meters; anything it throws counts as a failure. The
     * {@code bol.load.duration} sample covers the whole body, the extraction including closing the extractor.
     */
    private static long metered(String tableName, ExtractionMode mode, LockedLoad body) {
        try (LoadMeters.Handle meters = LOAD_METERS.start(tableName, mode)) {
            long rows = body.load(mode);
            meters.success(rows);
            return rows;
        }
    }
}
