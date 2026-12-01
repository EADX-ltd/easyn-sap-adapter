package com.eadx.bol.odptokafka.app.controller;

import com.eadx.bol.odptokafka.app.controller.FullLoadStatus.State;
import com.eadx.bol.odptokafka.app.error.http.BolHttpException;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.http.HttpStatus;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import static java.util.concurrent.TimeUnit.SECONDS;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The full-load pool on its own, without a Spring context: it takes at most its threads plus its
 * queue capacity of pending loads, refuses the next with 503, names its threads
 * {@code full-load-<n>}, and keeps the status of only the newest finished loads.
 */
class FullLoadExecutorTest {

    private final FullLoadExecutor executor = new FullLoadExecutor(1, 1, 100);

    @AfterEach
    void stopExecutor() {
        executor.shutdown();
    }

    @Test
    @DisplayName("the full-load pool refuses a load beyond its threads and queue with 503")
    void refusesBeyondCapacity() throws Exception {
        CountDownLatch started = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        AtomicBoolean ranA = new AtomicBoolean();
        AtomicBoolean ranB = new AtomicBoolean();

        FullLoadStatus running = executor.submit("A", () -> {
            started.countDown();
            await(release);
            ranA.set(true);
            return 1L;
        });
        assertTrue(started.await(5, SECONDS), "load A started on the pool's only thread");
        FullLoadStatus queued = executor.submit("B", () -> {
            ranB.set(true);
            return 2L;
        });

        BolHttpException refused = assertThrows(BolHttpException.class, () -> executor.submit("C", () -> 3L));
        assertEquals(HttpStatus.SERVICE_UNAVAILABLE, refused.getHttpStatus(), "status of the refused load");
        assertTrue(refused.getMessage().contains("queue is full"),
                "message of the load refused on a full queue: " + refused.getMessage());

        release.countDown();
        executor.completion(running.id()).get(5, SECONDS);
        executor.completion(queued.id()).get(5, SECONDS);
        assertTrue(ranA.get(), "the running load A completed");
        assertTrue(ranB.get(), "the queued load B completed");
    }

    @Test
    @DisplayName("full loads run on threads named full-load-")
    void namedThreads() throws Exception {
        AtomicReference<String> threadName = new AtomicReference<>();
        FullLoadStatus accepted = executor.submit("A", () -> {
            threadName.set(Thread.currentThread().getName());
            return 0L;
        });
        executor.completion(accepted.id()).get(5, SECONDS);

        assertTrue(threadName.get().startsWith("full-load-"), "name of the pool thread: " + threadName.get());
    }

    @Test
    @DisplayName("a full load ending in an Error is stored FAILED with the error's message as cause")
    void storesErrorAsFailedWithItsMessage() throws Exception {
        FullLoadStatus accepted = executor.submit("A", () -> {
            throw new Error("simulated error ending the load");
        });
        executor.completion(accepted.id()).get(5, SECONDS);

        FullLoadStatus end = executor.status(accepted.id()).orElseThrow();
        assertEquals(State.FAILED, end.state(), "state of the load ended by an Error");
        assertEquals("simulated error ending the load", end.cause(), "cause of the load ended by an Error");
    }

    @Test
    @DisplayName("a full load submitted after stop is refused with 503 naming the stopping executor")
    void refusesAfterStopAsStopping() {
        executor.stop();

        BolHttpException refused = assertThrows(BolHttpException.class, () -> executor.submit("A", () -> 1L));
        assertEquals(HttpStatus.SERVICE_UNAVAILABLE, refused.getHttpStatus(), "status of the load refused after stop");
        assertTrue(refused.getMessage().contains("stopping"),
                "message of the load refused after stop names stopping: " + refused.getMessage());
        assertFalse(refused.getMessage().contains("queue is full"),
                "message of the load refused after stop: " + refused.getMessage());
    }

    @Test
    @DisplayName("only the newest finished full loads are kept")
    void keepsNewestFinished() throws Exception {
        FullLoadExecutor keepingTwo = new FullLoadExecutor(1, 1, 2);
        try {
            FullLoadStatus a = keepingTwo.submit("A", () -> 1L);
            keepingTwo.completion(a.id()).get(5, SECONDS);
            FullLoadStatus b = keepingTwo.submit("B", () -> 2L);
            keepingTwo.completion(b.id()).get(5, SECONDS);
            FullLoadStatus c = keepingTwo.submit("C", () -> 3L);
            keepingTwo.completion(c.id()).get(5, SECONDS);

            assertTrue(keepingTwo.status(a.id()).isEmpty(), "status of the oldest finished load A is evicted");
            assertEquals(State.DONE, keepingTwo.status(b.id()).orElseThrow().state(), "state of load B");
            assertEquals(State.DONE, keepingTwo.status(c.id()).orElseThrow().state(), "state of load C");
        } finally {
            keepingTwo.shutdown();
        }
    }

    private static void await(CountDownLatch latch) {
        try {
            if (!latch.await(10, TimeUnit.SECONDS)) {
                throw new IllegalStateException("release latch not counted down");
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(e);
        }
    }
}
