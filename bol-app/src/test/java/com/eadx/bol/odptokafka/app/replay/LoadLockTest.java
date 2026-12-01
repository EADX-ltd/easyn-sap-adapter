package com.eadx.bol.odptokafka.app.replay;

import com.eadx.bol.odptokafka.adapter.odp.OdpDataProvider;
import com.eadx.bol.odptokafka.adapter.service.base.AbstractOdpService;
import com.eadx.bol.odptokafka.adapter.service.base.OdpService;
import com.eadx.bol.odptokafka.adapter.service.base.OdpServiceTestAccess;
import com.eadx.bol.odptokafka.adapter.tasks.base.BaseSchedulerTask;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.ReentrantLock;

import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;

/**
 * A load of a table runs only under its table lock. The service is the real one from the
 * replay rig; its SAP boundary is a bare mock, so any load that reaches SAP fails, which these tests
 * never need: they observe the lock, not the rows.
 */
@ExtendWith(NativeJcoLibrary.class)
class LoadLockTest {

    private static final String TABLE = SampleRecording.TABLE;

    private final ExecutorService threads = Executors.newFixedThreadPool(2);

    @AfterEach
    void stopThreads() {
        threads.shutdownNow();
    }

    @Test
    @DisplayName("a second load of a table waits while a wrapper holds the table lock")
    void secondLoadWaitsForTheLock() throws Exception {
        AbstractOdpService<Object, Object, Object> service = service();
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        service.addLoadWrapper(load -> {
            entered.countDown();
            try {
                release.await();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            return 0L;
        });

        Future<?> first = threads.submit(() -> service.loadBatches(OdpService.ExtractionMode.D));
        assertTrue(entered.await(5, TimeUnit.SECONDS), "table " + TABLE + ": the wrapper never ran");
        // the inner wrapper queue is empty, so this load would reach the failing SAP mock: only its timing counts
        AtomicReference<Thread> secondThread = new AtomicReference<>();
        Future<?> second = threads.submit(() -> {
            secondThread.set(Thread.currentThread());
            return service.loadBatches(OdpService.ExtractionMode.D);
        });

        ReentrantLock lock = OdpServiceTestAccess.tableLock(service);
        await("table " + TABLE + ": the second load's thread queues on the table lock")
                .atMost(Duration.ofSeconds(5))
                .until(() -> {
                    Thread t = secondThread.get();
                    return t != null && lock.hasQueuedThread(t);
                });
        assertFalse(second.isDone(), "table " + TABLE + ": a second load ran while a wrapper held the table lock");

        release.countDown();
        first.get(5, TimeUnit.SECONDS);
        awaitDone(second);
    }

    @Test
    @DisplayName("a load outside the table lock is refused")
    void loadOutsideTheLockIsRefused() throws Exception {
        AbstractOdpService<Object, Object, Object> service = service();

        assertThrows(IllegalStateException.class, () -> OdpServiceTestAccess.loadInternal(service, OdpService.ExtractionMode.D),
                "table " + TABLE + ": loadInternal ran without the table lock");
    }

    @Test
    @DisplayName("a load handle kept past its wrapper is refused")
    void handleKeptPastItsWrapperIsRefused() throws Exception {
        AbstractOdpService<Object, Object, Object> service = service();
        AtomicReference<OdpService.LockedLoad> kept = new AtomicReference<>();
        service.addLoadWrapper(load -> {
            kept.set(load);
            return 0L;
        });

        service.loadBatches(OdpService.ExtractionMode.D);

        assertThrows(IllegalStateException.class, () -> kept.get().load(OdpService.ExtractionMode.D),
                "table " + TABLE + ": a load handle loaded after its wrapper released the table lock");
    }

    @Test
    @DisplayName("a delta tick skips while another load holds the table lock")
    void deltaTickSkipsWhileTheLockIsHeld() throws Exception {
        OdpDataProvider provider = mock(OdpDataProvider.class);
        AbstractOdpService<Object, Object, Object> service = service(provider);
        DeltaTask task = new DeltaTask(service);
        ReentrantLock lock = OdpServiceTestAccess.tableLock(service);

        lock.lock();
        try {
            Future<?> tick = threads.submit(task::executeDeltaLoad);
            try {
                tick.get(2, TimeUnit.SECONDS);
            } catch (TimeoutException e) {
                throw new AssertionError("table " + TABLE + ": the delta tick waited for the table lock", e);
            }
            verify(provider, never()).getDestination();
        } finally {
            lock.unlock();
        }
    }

    /** A per-table scheduler task: it only passes its table's load service on. */
    private static final class DeltaTask extends BaseSchedulerTask<Object, Object, Object> {
        DeltaTask(OdpService<Object, Object, Object> service) {
            super(service, true, List.of(""));
        }
    }

    private static void awaitDone(Future<?> load) throws InterruptedException {
        try {
            load.get(5, TimeUnit.SECONDS);
        } catch (java.util.concurrent.ExecutionException failedLoad) {
            // the load itself fails at the SAP mock; it finished, which is what is asserted
        } catch (java.util.concurrent.TimeoutException e) {
            throw new AssertionError("table " + TABLE + ": the second load did not complete after the lock was released", e);
        }
    }

    private static AbstractOdpService<Object, Object, Object> service() throws Exception {
        return service(mock(OdpDataProvider.class));
    }

    private static AbstractOdpService<Object, Object, Object> service(OdpDataProvider provider) throws Exception {
        OdpReplayRig rig = OdpReplayRig.of(TABLE, provider, "1000000");
        @SuppressWarnings("unchecked") // reason: the rig holds the sample service with its type arguments erased
        AbstractOdpService<Object, Object, Object> table = (AbstractOdpService<Object, Object, Object>) rig.service();
        return table;
    }
}
