package com.eadx.bol.odptokafka.adapter.service.base;

import com.eadx.bol.odptokafka.adapter.service.base.OdpService.ExtractionMode;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.OptionalLong;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The table lock of {@link TableLoadGate} as a second caller meets it: a load that does not get the lock within its
 * wait is refused, a try-load is skipped and a reset is refused while another thread holds the lock, a free lock runs
 * the action and is released after it, and the running load's id is current only while its body runs. A helper
 * thread holds the lock; no SAP, no Kafka.
 */
class TableLoadGateLockTest {

    private static final String TABLE = "SAMPLE_TABLE";

    private final TableLoadGate<String, Object, Object> gate = new TableLoadGate<>();

    @Test
    @DisplayName("a load is refused with TableLockedException when another thread holds the lock for the whole wait")
    void loadRefusedWhenLockStaysHeld() throws InterruptedException {
        AtomicBoolean bodyRan = new AtomicBoolean();
        LockHolder holder = new LockHolder(gate);
        try {
            TableLockedException refused = assertThrows(TableLockedException.class,
                    () -> gate.load(ExtractionMode.F, 1L, TABLE, mode -> {
                        bodyRan.set(true);
                        return 1L;
                    }, Duration.ofMillis(50)));
            assertTrue(refused.getMessage().contains(TABLE), "refusal message names the table");
        } finally {
            holder.release();
        }
        assertFalse(bodyRan.get(), "load body ran although the lock was refused");
    }

    @Test
    @DisplayName("tryLoad skips the body and returns empty while another thread holds the lock")
    void tryLoadSkippedWhenLockHeld() throws InterruptedException {
        AtomicBoolean bodyRan = new AtomicBoolean();
        LockHolder holder = new LockHolder(gate);
        try {
            OptionalLong rows = gate.tryLoad(ExtractionMode.D, TABLE, mode -> {
                bodyRan.set(true);
                return 1L;
            });
            assertEquals(OptionalLong.empty(), rows, "rows of a skipped try-load");
        } finally {
            holder.release();
        }
        assertFalse(bodyRan.get(), "try-load body ran although another thread held the lock");
    }

    @Test
    @DisplayName("runIfFree refuses with TableLockedException while another thread holds the lock and does not run the action")
    void runIfFreeRefusedWhenLockHeld() throws InterruptedException {
        AtomicBoolean actionRan = new AtomicBoolean();
        LockHolder holder = new LockHolder(gate);
        try {
            assertThrows(TableLockedException.class, () -> gate.runIfFree(TABLE, () -> actionRan.set(true)));
        } finally {
            holder.release();
        }
        assertFalse(actionRan.get(), "action ran although another thread held the lock");
    }

    @Test
    @DisplayName("runIfFree runs the action under the lock and releases the lock afterwards")
    void runIfFreeRunsUnderLockAndReleases() {
        AtomicBoolean heldDuringAction = new AtomicBoolean();
        gate.runIfFree(TABLE, () -> heldDuringAction.set(gate.heldByCurrentThread()));
        assertTrue(heldDuringAction.get(), "lock held by the current thread while the action ran");
        assertFalse(gate.lock().isLocked(), "lock still taken after the action");
    }

    @Test
    @DisplayName("the running load's id is current while its body runs and cleared when the load ends")
    void currentLoadIdOnlyWhileBodyRuns() {
        AtomicReference<Long> seen = new AtomicReference<>();
        long rows = gate.load(ExtractionMode.F, 42L, TABLE, mode -> {
            seen.set(gate.currentLoadId());
            return 3L;
        }, Duration.ofSeconds(1));
        assertEquals(3L, rows, "rows returned by the load");
        assertEquals(42L, seen.get(), "current load id seen by the body");
        assertNull(gate.currentLoadId(), "current load id after the load ended");
        assertFalse(gate.heldByCurrentThread(), "lock held after the load ended");
    }

    /** A thread that takes the table lock and keeps it until {@link #release()}. */
    private static final class LockHolder {
        private final CountDownLatch released = new CountDownLatch(1);
        private final Thread thread;

        LockHolder(TableLoadGate<?, ?, ?> gate) throws InterruptedException {
            CountDownLatch taken = new CountDownLatch(1);
            thread = new Thread(() -> {
                gate.lock().lock();
                try {
                    taken.countDown();
                    released.await();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                } finally {
                    gate.lock().unlock();
                }
            }, "table-lock-holder");
            thread.start();
            assertTrue(taken.await(5, TimeUnit.SECONDS), "holder thread took the table lock within 5 s");
        }

        void release() throws InterruptedException {
            released.countDown();
            thread.join(TimeUnit.SECONDS.toMillis(5));
        }
    }
}
