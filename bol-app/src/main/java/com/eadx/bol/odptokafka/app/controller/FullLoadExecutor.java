package com.eadx.bol.odptokafka.app.controller;

import com.eadx.bol.odptokafka.app.controller.FullLoadStatus.State;
import com.eadx.bol.odptokafka.app.error.http.BolHttpException;
import jakarta.annotation.PreDestroy;
import lombok.extern.slf4j.Slf4j;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.SmartLifecycle;
import org.springframework.http.HttpStatus;
import org.springframework.scheduling.concurrent.CustomizableThreadFactory;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.util.ArrayDeque;
import java.util.Deque;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.function.LongSupplier;

/**
 * The bounded pool that runs the full loads requested over REST, on threads named
 * {@code full-load-<n>}. At most one load per table is queued or running: a second one for that
 * table is refused with 409 naming the first load's id. A load the pool cannot take is refused with
 * 503 instead of being accepted and never run. Every accepted load gets an id under which its status
 * can be read; the statuses of the newest 100 finished loads are kept, active loads always. Deliberately not a
 * {@link java.util.concurrent.Executor} bean, so Spring Boot's own task executor stays as it is.
 *
 * <p>As a {@link SmartLifecycle} it is stopped when the context closes, before any bean is destroyed,
 * so before the producer and ODP beans close: it takes no more loads, interrupts the running
 * ones, drops the queued ones (stored FAILED, never started) and waits at most 30 s for its threads.
 */
@Component
@ConditionalOnProperty(name = "odp.services.enabled", havingValue = "true")
@Slf4j
public class FullLoadExecutor implements SmartLifecycle {

    static final String DROPPED_CAUSE = "dropped: the application stopped before the load started";

    private static final int DEFAULT_THREADS = 2;
    private static final int DEFAULT_QUEUE_CAPACITY = 20;
    private static final int DEFAULT_RETAINED_FINISHED = 100;
    private static final Duration DEFAULT_STOP_WAIT = Duration.ofSeconds(30);

    private final ThreadPoolExecutor pool;
    private final int retainedFinished;
    private final Duration stopWait;
    private final Object lock = new Object();
    private final Map<String, FullLoadRun> activeByTable = new HashMap<>();
    private final Map<String, FullLoadRun> loads = new HashMap<>();
    /** Ids of the finished loads still kept in {@link #loads}, oldest first; active loads are never here. */
    private final Deque<String> finishedIds = new ArrayDeque<>();
    private volatile boolean running;

    /** Builds the pool with 2 threads and a queue of 20 loads, keeping the newest 100 finished statuses. */
    public FullLoadExecutor() {
        this(DEFAULT_THREADS, DEFAULT_QUEUE_CAPACITY, DEFAULT_RETAINED_FINISHED);
    }

    FullLoadExecutor(int threads, int queueCapacity, int retainedFinished) {
        this(threads, queueCapacity, retainedFinished, DEFAULT_STOP_WAIT);
    }

    FullLoadExecutor(int threads, int queueCapacity, int retainedFinished, Duration stopWait) {
        this.retainedFinished = retainedFinished;
        this.stopWait = stopWait;
        this.pool = new ThreadPoolExecutor(threads, threads, 0L, TimeUnit.MILLISECONDS,
                new ArrayBlockingQueue<>(queueCapacity), new CustomizableThreadFactory("full-load-"));
    }

    /**
     * Accepts a full load of the table and runs it on the pool. Its end is logged with the record
     * count or with the exception or error it failed with.
     *
     * @param table the table the load extracts; at most one load per table is queued or running
     * @param load  the load, answering the number of records it extracted
     * @return the status of the accepted load, taken at submission ({@link State#QUEUED})
     * @throws BolHttpException with 409 when a load of the table is queued or running, with 503 when
     *                          every thread is busy and the queue is full or when the executor is
     *                          stopping
     */
    public FullLoadStatus submit(String table, LongSupplier load) {
        synchronized (lock) {
            if (pool.isShutdown()) {
                throw stopping(null);
            }
            FullLoadRun active = activeByTable.get(table);
            if (active != null) {
                throw new BolHttpException("Full load of table " + table + " is already queued or running: "
                        + active.id, HttpStatus.CONFLICT);
            }
            FullLoadRun run = new FullLoadRun(UUID.randomUUID().toString(), table, load);
            FullLoadStatus queued = run.status;
            try {
                pool.execute(run);
            } catch (RejectedExecutionException e) {
                if (pool.isShutdown()) {
                    throw stopping(e);
                }
                throw new BolHttpException("Full-load queue is full; retry when a running load has finished",
                        HttpStatus.SERVICE_UNAVAILABLE, e);
            }
            activeByTable.put(table, run);
            loads.put(run.id, run);
            return queued;
        }
    }

    /** Builds the 503 refusal of a load submitted once the pool is shut down, with its cause if any. */
    private static BolHttpException stopping(Throwable cause) {
        return new BolHttpException("Full-load executor is stopping; no new load is accepted",
                HttpStatus.SERVICE_UNAVAILABLE, cause);
    }

    /**
     * Reads the current status of an accepted load.
     *
     * @param id the id the load was accepted with
     * @return the load's status (QUEUED, RUNNING, DONE with its record count or FAILED with its cause),
     * empty when no load has the id or its finished status is no longer kept
     */
    public Optional<FullLoadStatus> status(String id) {
        synchronized (lock) {
            return Optional.ofNullable(loads.get(id)).map(run -> run.status);
        }
    }

    /**
     * Test seam: completes once the load's final state is stored and its table released.
     *
     * @throws NoSuchElementException when no load has the id
     */
    public CompletableFuture<Void> completion(String id) {
        synchronized (lock) {
            FullLoadRun run = loads.get(id);
            if (run == null) {
                throw new NoSuchElementException("No full load with id " + id);
            }
            return run.completion;
        }
    }

    /** Number of loads ever handed to the pool (approximate, as {@link ThreadPoolExecutor#getTaskCount()}). */
    long submittedTasks() {
        return pool.getTaskCount();
    }

    /** Marks the executor running; its pool takes loads from construction on. */
    @Override
    public void start() {
        running = true;
    }

    /**
     * Stops taking loads, interrupts the running ones, stores every queued one FAILED as dropped
     * without starting it, and waits a bounded time for the pool's threads to end. Idempotent.
     */
    @Override
    public void stop() {
        List<Runnable> dropped = pool.shutdownNow();
        for (Runnable queued : dropped) {
            if (queued instanceof FullLoadRun run) {
                run.finish(new FullLoadStatus(run.id, run.table, State.FAILED, null, DROPPED_CAUSE));
            }
        }
        try {
            if (!pool.awaitTermination(stopWait.toMillis(), TimeUnit.MILLISECONDS)) {
                log.warn("Full loads still running {} after the stop; leaving them", stopWait);
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        running = false;
    }

    /**
     * Tells whether the executor has been started and not yet stopped.
     *
     * @return {@code true} between {@link #start()} and {@link #stop()}
     */
    @Override
    public boolean isRunning() {
        return running;
    }

    /**
     * Names the phase the executor stops in; every phase stops before any bean is destroyed.
     *
     * @return {@link SmartLifecycle#DEFAULT_PHASE}
     */
    @Override
    public int getPhase() {
        return DEFAULT_PHASE;
    }

    /** Stops the executor when it was built outside a Spring context or the lifecycle stop did not run. */
    @PreDestroy
    void shutdown() {
        stop();
    }

    /** One accepted load: its id, its table, its current status and the future completed at its end. */
    private final class FullLoadRun implements Runnable {

        private final String id;
        private final String table;
        private final LongSupplier load;
        private final CompletableFuture<Void> completion = new CompletableFuture<>();
        private volatile FullLoadStatus status;

        FullLoadRun(String id, String table, LongSupplier load) {
            this.id = id;
            this.table = table;
            this.load = load;
            this.status = new FullLoadStatus(id, table, State.QUEUED, null, null);
        }

        @Override
        public void run() {
            status = new FullLoadStatus(id, table, State.RUNNING, null, null);
            FullLoadStatus end = new FullLoadStatus(id, table, State.FAILED, null, null);
            try {
                long records = load.getAsLong();
                log.info("Full load of table {} finished with {} records", table, records);
                end = new FullLoadStatus(id, table, State.DONE, records, null);
            } catch (Throwable t) {
                Throwable cause = t instanceof CompletionException && t.getCause() != null ? t.getCause() : t;
                log.error("Full load of table {} failed", table, cause);
                end = new FullLoadStatus(id, table, State.FAILED, null, cause.getMessage());
                if (t instanceof Error error) {
                    throw error;
                }
            } finally {
                finish(end);
            }
        }

        private void finish(FullLoadStatus end) {
            synchronized (lock) {
                status = end;
                activeByTable.remove(table, this);
                finishedIds.addLast(id);
                while (finishedIds.size() > retainedFinished) {
                    loads.remove(finishedIds.removeFirst());
                }
            }
            completion.complete(null);
        }
    }
}
