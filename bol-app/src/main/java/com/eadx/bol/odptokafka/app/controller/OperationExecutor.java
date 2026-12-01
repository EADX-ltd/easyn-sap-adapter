package com.eadx.bol.odptokafka.app.controller;

import com.eadx.bol.odptokafka.app.error.http.BolHttpException;
import com.eadx.bol.odptokafka.app.operation.OperationStatus;
import com.eadx.bol.odptokafka.app.operation.OperationStatus.State;
import jakarta.annotation.PreDestroy;
import lombok.extern.slf4j.Slf4j;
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
import java.util.function.Supplier;

/**
 * The bounded pool that runs long REST operations (reset of every table, creation of every view,
 * the monitoring trigger) off the request thread, on threads named {@code operation-<n>}. At most one
 * run per operation name is queued or running: a second one is refused with 409 naming the first
 * run's id. A run the pool cannot take is refused with 503 instead of being accepted and never run.
 * Every accepted run gets an id under which its status can be read; the statuses of the newest 100
 * finished runs are kept, active runs always. Deliberately not a {@link java.util.concurrent.Executor}
 * bean, so Spring Boot's own task executor stays as it is. Unconditional, because the controllers that
 * use it run in different roles.
 *
 * <p>As a {@link SmartLifecycle} it is stopped when the context closes, before any bean is destroyed:
 * it takes no more runs, interrupts the running ones, drops the queued ones (stored FAILED, never
 * started) and waits at most 30 s for its threads.
 */
@Component
@Slf4j
public class OperationExecutor implements SmartLifecycle {

    static final String DROPPED_CAUSE = "dropped: the application stopped before the operation started";

    private static final int DEFAULT_THREADS = 2;
    private static final int DEFAULT_QUEUE_CAPACITY = 10;
    private static final int DEFAULT_RETAINED_FINISHED = 100;
    private static final Duration DEFAULT_STOP_WAIT = Duration.ofSeconds(30);

    private final ThreadPoolExecutor pool;
    private final int retainedFinished;
    private final Duration stopWait;
    private final Object lock = new Object();
    private final Map<String, OperationRun> activeByName = new HashMap<>();
    private final Map<String, OperationRun> runs = new HashMap<>();
    /** Ids of the finished runs still kept in {@link #runs}, oldest first; active runs are never here. */
    private final Deque<String> finishedIds = new ArrayDeque<>();
    private volatile boolean running;

    /** Builds the pool with 2 threads and a queue of 10 runs, keeping the newest 100 finished statuses. */
    public OperationExecutor() {
        this(DEFAULT_THREADS, DEFAULT_QUEUE_CAPACITY, DEFAULT_RETAINED_FINISHED, DEFAULT_STOP_WAIT);
    }

    OperationExecutor(int threads, int queueCapacity, int retainedFinished, Duration stopWait) {
        this.retainedFinished = retainedFinished;
        this.stopWait = stopWait;
        this.pool = new ThreadPoolExecutor(threads, threads, 0L, TimeUnit.MILLISECONDS,
                new ArrayBlockingQueue<>(queueCapacity), new CustomizableThreadFactory("operation-"));
    }

    /**
     * Accepts a run of an operation over tables and executes it on the pool. The run ends
     * {@link State#DONE} with the result's summary as outcome when no table failed, and
     * {@link State#FAILED} with the summary as cause when any table failed; in both cases its status
     * lists every table of the result. Work that throws ends FAILED with the exception's message and no
     * tables.
     *
     * @param name the operation's name; at most one run per name is queued or running
     * @param work the work, answering its summary and the outcome of every table it handled
     * @return the status of the accepted run, taken at submission ({@link State#QUEUED})
     * @throws BolHttpException with 409 when a run of the operation is queued or running, with 503 when
     *                          every thread is busy and the queue is full
     */
    public OperationStatus submitTables(String name, Supplier<OperationResult> work) {
        synchronized (lock) {
            OperationRun active = activeByName.get(name);
            if (active != null) {
                throw new BolHttpException("Operation " + name + " is already queued or running: "
                        + active.id, HttpStatus.CONFLICT);
            }
            OperationRun run = new OperationRun(UUID.randomUUID().toString(), name, work);
            OperationStatus queued = run.status;
            try {
                pool.execute(run);
            } catch (RejectedExecutionException e) {
                throw new BolHttpException("Operation queue is full; retry when a running operation has finished",
                        HttpStatus.SERVICE_UNAVAILABLE);
            }
            activeByName.put(name, run);
            runs.put(run.id, run);
            return queued;
        }
    }

    /**
     * Reads the current status of an accepted run.
     *
     * @param id the id the run was accepted with
     * @return the run's status (QUEUED, RUNNING, DONE with its outcome or FAILED with its cause),
     * empty when no run has the id or its finished status is no longer kept
     */
    public Optional<OperationStatus> status(String id) {
        synchronized (lock) {
            return Optional.ofNullable(runs.get(id)).map(run -> run.status);
        }
    }

    /**
     * Test seam: completes once the run's final state is stored and its operation name released.
     *
     * @throws NoSuchElementException when no run has the id
     */
    public CompletableFuture<Void> completion(String id) {
        synchronized (lock) {
            OperationRun run = runs.get(id);
            if (run == null) {
                throw new NoSuchElementException("No operation run with id " + id);
            }
            return run.completion;
        }
    }

    /** Marks the executor running; its pool takes runs from construction on. */
    @Override
    public void start() {
        running = true;
    }

    /**
     * Stops taking runs, interrupts the running ones, stores every queued one FAILED as dropped
     * without starting it, and waits a bounded time for the pool's threads to end. Idempotent.
     */
    @Override
    public void stop() {
        List<Runnable> dropped = pool.shutdownNow();
        for (Runnable queued : dropped) {
            if (queued instanceof OperationRun run) {
                run.finish(new OperationStatus(run.id, run.name, State.FAILED, null, DROPPED_CAUSE, null));
            }
        }
        try {
            if (!pool.awaitTermination(stopWait.toMillis(), TimeUnit.MILLISECONDS)) {
                log.warn("Operations still running {} after the stop; leaving them", stopWait);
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

    /** One accepted run: its id, its operation name, its current status and the future completed at its end. */
    private final class OperationRun implements Runnable {

        private final String id;
        private final String name;
        private final Supplier<OperationResult> work;
        private final CompletableFuture<Void> completion = new CompletableFuture<>();
        private volatile OperationStatus status;

        OperationRun(String id, String name, Supplier<OperationResult> work) {
            this.id = id;
            this.name = name;
            this.work = work;
            this.status = new OperationStatus(id, name, State.QUEUED, null, null, null);
        }

        @Override
        public void run() {
            status = new OperationStatus(id, name, State.RUNNING, null, null, null);
            OperationStatus end = new OperationStatus(id, name, State.FAILED, null, null, null);
            try {
                OperationResult result = work.get();
                if (result.anyFailed()) {
                    log.error("Operation {} failed: {}", name, result.summary());
                    end = new OperationStatus(id, name, State.FAILED, null, result.summary(), result.tables());
                } else {
                    log.info("Operation {} finished: {}", name, result.summary());
                    end = new OperationStatus(id, name, State.DONE, result.summary(), null, result.tables());
                }
            } catch (RuntimeException e) {
                Throwable cause = e instanceof CompletionException && e.getCause() != null ? e.getCause() : e;
                log.error("Operation {} failed", name, cause);
                end = new OperationStatus(id, name, State.FAILED, null, cause.getMessage(), null);
            } finally {
                finish(end);
            }
        }

        private void finish(OperationStatus end) {
            synchronized (lock) {
                status = end;
                activeByName.remove(name, this);
                finishedIds.addLast(id);
                while (finishedIds.size() > retainedFinished) {
                    runs.remove(finishedIds.removeFirst());
                }
            }
            completion.complete(null);
        }
    }
}
