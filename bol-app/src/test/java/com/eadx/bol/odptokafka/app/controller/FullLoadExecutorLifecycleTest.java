package com.eadx.bol.odptokafka.app.controller;

import com.eadx.bol.odptokafka.app.controller.FullLoadStatus.State;
import jakarta.annotation.PreDestroy;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;
import org.springframework.core.env.MapPropertySource;

import java.time.Duration;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.LockSupport;

import static java.util.concurrent.TimeUnit.SECONDS;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The full-load pool inside a plain Spring context: closing the context interrupts the running load,
 * drops the queued one (FAILED, never started) and leaves no live {@code full-load-} thread when close
 * returns (the held load lingers after its interrupt, so a stop that does not wait is caught), and all of
 * that happens before a bean standing for the producer and ODP beans is destroyed, even
 * though that bean depends on the pool and would normally be destroyed first.
 */
class FullLoadExecutorLifecycleTest {

    /** How long the load thread may still run after close returns: pool termination to the thread's own exit. */
    private static final long JOIN_GRACE_MILLIS = 20;
    /** How long the held load keeps running after its interrupt, so only a stop that waits sees it end. */
    private static final long LINGER_NANOS = Duration.ofMillis(500).toNanos();

    private final CountDownLatch started = new CountDownLatch(1);
    private final CountDownLatch release = new CountDownLatch(1);
    private final CountDownLatch interrupted = new CountDownLatch(1);
    private final AtomicReference<Thread> loadThread = new AtomicReference<>();
    private final AtomicBoolean queuedStarted = new AtomicBoolean();
    private final AtomicBoolean interruptedBeforeOtherBeansClosed = new AtomicBoolean();

    @Test
    @DisplayName("closing the context interrupts the running full load, drops the queued one and leaves no "
            + "full-load thread, before the other beans close")
    void closeStopsFullLoadsBeforeOtherBeans() throws InterruptedException {
        AnnotationConfigApplicationContext context = new AnnotationConfigApplicationContext();
        context.getEnvironment().getPropertySources()
                .addFirst(new MapPropertySource("test", Map.of("odp.services.enabled", "true")));
        context.registerBean("fullLoadExecutor", FullLoadExecutor.class,
                () -> new FullLoadExecutor(1, 1, 100, Duration.ofSeconds(5)));
        context.registerBean("closingService", ClosingService.class,
                () -> new ClosingService(interrupted, interruptedBeforeOtherBeansClosed),
                definition -> definition.setDependsOn("fullLoadExecutor"));
        context.refresh();
        FullLoadExecutor executor = context.getBean(FullLoadExecutor.class);
        try {
            executor.submit("A", this::heldLoad);
            assertTrue(started.await(5, SECONDS), "load A started");
            FullLoadStatus queued = executor.submit("B", () -> {
                queuedStarted.set(true);
                return 0L;
            });

            context.close();

            assertEquals(0, interrupted.getCount(), "running load interrupted by close");
            assertFalse(queuedStarted.get(), "queued load never started");
            FullLoadStatus dropped = executor.status(queued.id()).orElseThrow();
            assertEquals(State.FAILED, dropped.state());
            assertEquals("dropped: the application stopped before the load started", dropped.cause());
            Thread thread = loadThread.get();
            assertTrue(thread.getName().startsWith("full-load-"), "load A ran on a full-load- thread");
            thread.join(JOIN_GRACE_MILLIS);
            assertFalse(thread.isAlive(), "no live full-load- thread after close");
            assertTrue(interruptedBeforeOtherBeansClosed.get(), "load interrupted before the other beans closed");
        } finally {
            release.countDown();
            context.close();
        }
    }

    private long heldLoad() {
        loadThread.set(Thread.currentThread());
        started.countDown();
        try {
            release.await(30, SECONDS);
        } catch (InterruptedException e) {
            interrupted.countDown();
            long deadline = System.nanoTime() + LINGER_NANOS;
            for (long left = LINGER_NANOS; left > 0; left = deadline - System.nanoTime()) {
                LockSupport.parkNanos(left);
            }
            Thread.currentThread().interrupt();
            throw new IllegalStateException("interrupted", e);
        }
        return 0L;
    }

    /** Stands for the producer and ODP beans: records at its destruction whether load A was interrupted. */
    static final class ClosingService {

        private final CountDownLatch interrupted;
        private final AtomicBoolean recorded;

        ClosingService(CountDownLatch interrupted, AtomicBoolean recorded) {
            this.interrupted = interrupted;
            this.recorded = recorded;
        }

        @PreDestroy
        void close() {
            recorded.set(interrupted.getCount() == 0);
        }
    }
}
