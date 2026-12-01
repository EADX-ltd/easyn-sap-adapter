package com.eadx.bol.odptokafka.app.controller;

import com.eadx.bol.odptokafka.app.error.http.BolHttpException;
import com.eadx.bol.odptokafka.app.operation.OperationStatus;
import com.eadx.bol.odptokafka.app.operation.OperationStatus.State;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.http.HttpStatus;

import java.time.Duration;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicReference;

import static java.util.concurrent.TimeUnit.SECONDS;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The background-operation pool on its own, without a Spring context: an operation runs off the
 * caller's thread, its status stays readable from QUEUED to DONE or FAILED, a second run of the same
 * operation while one is active is refused with 409, and a stop drops the queued runs as FAILED.
 */
class OperationExecutorTest {

    private final OperationExecutor executor = new OperationExecutor(1, 1, 100, Duration.ofSeconds(5));

    @AfterEach
    void stopExecutor() {
        executor.shutdown();
    }

    @Test
    @DisplayName("submitTables answers QUEUED and the run ends DONE with its outcome")
    void submitThenDone() throws Exception {
        CountDownLatch release = new CountDownLatch(1);
        AtomicReference<String> threadName = new AtomicReference<>();
        Thread caller = Thread.currentThread();

        OperationStatus accepted = executor.submitTables("reset-all", () -> {
            threadName.set(Thread.currentThread().getName());
            await(release);
            return new OperationResult("2 tables reset", null);
        });

        assertEquals(State.QUEUED, accepted.state(), "state answered by submitTables");
        assertEquals("reset-all", accepted.operation(), "operation answered by submitTables");
        assertNull(accepted.outcome(), "no outcome before the run ends");
        release.countDown();
        executor.completion(accepted.id()).get(5, SECONDS);

        OperationStatus end = executor.status(accepted.id()).orElseThrow();
        assertEquals(State.DONE, end.state(), "state of the finished run");
        assertEquals("2 tables reset", end.outcome(), "outcome of the finished run");
        assertNull(end.cause(), "no cause for a run that succeeded");
        assertNotEquals(caller.getName(), threadName.get(), "the work ran off the caller's thread");
        assertTrue(threadName.get().startsWith("operation-"), "name of the pool thread: " + threadName.get());
    }

    @Test
    @DisplayName("a failing run ends FAILED with its cause")
    void failingRun() throws Exception {
        OperationStatus accepted = executor.submitTables("create-all-views", () -> {
            throw new IllegalStateException("View creation failed for T023T");
        });
        executor.completion(accepted.id()).get(5, SECONDS);

        OperationStatus end = executor.status(accepted.id()).orElseThrow();
        assertEquals(State.FAILED, end.state(), "state of the failed run");
        assertEquals("View creation failed for T023T", end.cause(), "cause of the failed run");
        assertNull(end.outcome(), "no outcome for a failed run");
    }

    @Test
    @DisplayName("a second run of the same operation while one is active answers 409")
    void secondActiveRunConflicts() throws Exception {
        CountDownLatch started = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        OperationStatus first = executor.submitTables("monitoring", () -> {
            started.countDown();
            await(release);
            return new OperationResult("done", null);
        });
        assertTrue(started.await(5, SECONDS), "the first run started");

        BolHttpException refused = assertThrows(BolHttpException.class,
                () -> executor.submitTables("monitoring", () -> new OperationResult("second", null)));
        assertEquals(HttpStatus.CONFLICT, refused.getHttpStatus(), "status of the refused second run");
        assertTrue(refused.getMessage().contains(first.id()), "the refusal names the active run: "
                + refused.getMessage());

        release.countDown();
        executor.completion(first.id()).get(5, SECONDS);
        OperationStatus again = executor.submitTables("monitoring",
                () -> new OperationResult("again", null));
        executor.completion(again.id()).get(5, SECONDS);
        assertEquals("again", executor.status(again.id()).orElseThrow().outcome(),
                "a run of the operation is accepted once the first has ended");
    }

    @Test
    @DisplayName("stop marks queued runs FAILED as dropped")
    void stopDropsQueued() throws Exception {
        CountDownLatch started = new CountDownLatch(1);
        OperationStatus running = executor.submitTables("reset-all", () -> {
            started.countDown();
            try {
                new CountDownLatch(1).await();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException("interrupted");
            }
            return new OperationResult("never", null);
        });
        assertTrue(started.await(5, SECONDS), "the first run started on the pool's only thread");
        OperationStatus queued = executor.submitTables("create-all-views",
                () -> new OperationResult("never started", null));

        executor.stop();

        OperationStatus dropped = executor.status(queued.id()).orElseThrow();
        assertEquals(State.FAILED, dropped.state(), "state of the queued run after the stop");
        assertEquals("dropped: the application stopped before the operation started", dropped.cause(),
                "cause of the dropped run");
        executor.completion(running.id()).get(5, SECONDS);
        assertEquals(State.FAILED, executor.status(running.id()).orElseThrow().state(),
                "the interrupted running run ends FAILED");
    }

    private static void await(CountDownLatch latch) {
        try {
            assertTrue(latch.await(5, SECONDS), "latch released in time");
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(e);
        }
    }
}
