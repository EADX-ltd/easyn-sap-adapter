package com.eadx.bol.odptokafka.adapter.service.base;

import com.eadx.bol.odptokafka.adapter.service.base.OdpService.ExtractionMode;
import com.eadx.bol.odptokafka.common.metrics.MeterTags;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Metrics;
import io.micrometer.core.instrument.Timer;

import java.time.Clock;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

/**
 * The Micrometer meters of a table load, tagged {@code table} and {@code mode} ({@code FULL} or {@code DELTA}):
 * {@code bol.load.rows} (counter of rows sent to Kafka), {@code bol.load.duration} (timer, extra tag {@code outcome} =
 * {@code success}, {@code empty} for 0 rows, or {@code failure}), {@code bol.load.failures} (counter of loads that threw),
 * {@code bol.load.last.success} (gauge, epoch seconds of the last load that ended without an exception, 0 before the first)
 * and {@code bol.load.in.progress} (gauge, 1 while a load runs, else 0). The meters live in Micrometer's global registry,
 * which Spring Boot joins to its own registries, Prometheus included.
 * <p>
 * Tag {@code table} is the SAP table name with the compatibility-view prefix {@code NSDM_V_} removed, through
 * {@link MeterTags#table}, the same helper {@code bol.send.failures} uses, so every per-table meter of bol carries the
 * same name. A missing name is {@link MeterTags#UNKNOWN_TABLE}.
 * <p>
 * {@code bol.load.duration} times the whole extraction of the load, closing the extractor included (the body
 * {@link TableLoadGate} wraps). {@code bol.load.rows} exists from the first successful load, at 0 when every load was
 * empty.
 */
public final class LoadMeters {

    private static final LoadMeters GLOBAL = new LoadMeters(Metrics.globalRegistry, Clock.systemUTC());

    private final MeterRegistry registry;
    private final Clock clock;
    private final Map<Key, State> states = new ConcurrentHashMap<>();

    LoadMeters(MeterRegistry registry, Clock clock) {
        this.registry = registry;
        this.clock = clock;
    }

    /**
     * The one instance of the JVM, on Micrometer's global registry; its gauges read state shared by every service.
     *
     * @return the shared load meters
     */
    public static LoadMeters global() {
        return GLOBAL;
    }

    /**
     * Marks a load of {@code table} in {@code mode} as running; the returned handle records how it ended.
     *
     * @param table the SAP table name; tagged with the prefix {@code NSDM_V_} removed ({@link MeterTags#table})
     * @param mode  the extraction mode, the {@code mode} tag
     * @return the handle of this load
     */
    public Handle start(String table, ExtractionMode mode) {
        State state = states.computeIfAbsent(new Key(MeterTags.table(table), modeTag(mode)), this::register);
        state.inProgress.set(1);
        return new Handle(state, registry.config().clock().monotonicTime());
    }

    private State register(Key key) {
        State state = new State(key);
        Gauge.builder("bol.load.last.success", state.lastSuccess, AtomicLong::get)
                .tags("table", key.table, "mode", key.mode).strongReference(true)
                .description("Epoch seconds of the last load that ended without an exception").register(registry);
        Gauge.builder("bol.load.in.progress", state.inProgress, AtomicLong::get)
                .tags("table", key.table, "mode", key.mode).strongReference(true)
                .description("1 while a load of the table runs, else 0").register(registry);
        return state;
    }

    private static String modeTag(ExtractionMode mode) {
        return switch (mode) {
            case F -> "FULL";
            case D -> "DELTA";
        };
    }

    private record Key(String table, String mode) {
    }

    private static final class State {
        private final Key key;
        private final AtomicLong lastSuccess = new AtomicLong();
        private final AtomicLong inProgress = new AtomicLong();

        private State(Key key) {
            this.key = key;
        }
    }

    /** One running load; the first of {@link #success}, {@link #failure} or {@link #close} ends it, later calls do nothing. */
    public final class Handle implements AutoCloseable {

        private final State state;
        private final long startNanos;
        private boolean ended;

        private Handle(State state, long startNanos) {
            this.state = state;
            this.startNanos = startNanos;
        }

        /**
         * The load ended without an exception: counts its rows, records the timer sample ({@code success}, or {@code empty}
         * for 0 rows) and sets the last success. The {@code bol.load.rows} counter exists from the first success, 0 rows
         * included.
         *
         * @param rows the rows the load sent to Kafka
         */
        public void success(long rows) {
            if (end()) {
                Counter.builder("bol.load.rows").tags("table", state.key.table, "mode", state.key.mode)
                        .description("Rows a load sent to Kafka").register(registry).increment(rows);
                record(rows > 0 ? "success" : "empty");
                state.lastSuccess.set(clock.instant().getEpochSecond());
            }
        }

        /** The load threw: counts one failure and records a {@code failure} timer sample; the last success is kept. */
        public void failure() {
            if (end()) {
                Counter.builder("bol.load.failures").tags("table", state.key.table, "mode", state.key.mode)
                        .description("Loads that threw").register(registry).increment();
                record("failure");
            }
        }

        /** Records a failure when neither {@link #success} nor {@link #failure} ended the load. */
        @Override
        public void close() {
            failure();
        }

        private boolean end() {
            if (ended) {
                return false;
            }
            ended = true;
            state.inProgress.set(0);
            return true;
        }

        private void record(String outcome) {
            Timer.builder("bol.load.duration").tags("table", state.key.table, "mode", state.key.mode, "outcome", outcome)
                    .description("Duration of a load by outcome").register(registry)
                    .record(registry.config().clock().monotonicTime() - startNanos, TimeUnit.NANOSECONDS);
        }
    }
}
