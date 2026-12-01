package com.eadx.bol.odptokafka.adapter.tasks.base;

import com.eadx.bol.odptokafka.adapter.service.base.OdpService;
import jakarta.annotation.PostConstruct;
import lombok.Getter;
import lombok.extern.slf4j.Slf4j;

import java.util.List;
import java.util.Objects;

import static com.eadx.bol.odptokafka.common.util.Execution.runCatching;
import static com.eadx.bol.odptokafka.adapter.util.Measuring.callMeasuringRows;

/**
 * The delta task of one table, built and scheduled by the generic delta scheduler {@link DeltaSchedulerTasks}: a
 * scheduled tick runs the delta load of one table
 * through its {@link OdpService}, unless the scheduler is disabled or the table is loaded in full only. A failed load
 * is logged at ERROR and does not stop the later ticks.
 *
 * @param <KEY>  the key type of the table's records
 * @param <AVRO> the Avro type of the table's records
 * @param <DTO>  the DTO type the SAP rows are read into
 */
@Slf4j
public abstract class BaseSchedulerTask<KEY, AVRO, DTO> {

    @Getter
    protected final OdpService<KEY, DTO, AVRO> service;

    private final boolean schedulerEnabled;

    private final List<String> fullLoadViewsList;

    /**
     * Creates the delta scheduler of one table; {@link DeltaSchedulerTasks} passes its configuration through;
     * a null service or list is rejected naming it.
     *
     * @param service the load service of the table
     * @param schedulerEnabled whether a scheduled tick runs the delta load; false makes every tick a no-op
     * @param fullLoadViewsList the tables loaded in full only; the delta load of one of them does nothing
     */
    protected BaseSchedulerTask(OdpService<KEY, DTO, AVRO> service, boolean schedulerEnabled,
                                List<String> fullLoadViewsList) {
        this.service = Objects.requireNonNull(service, "service");
        this.schedulerEnabled = schedulerEnabled;
        this.fullLoadViewsList = List.copyOf(Objects.requireNonNull(fullLoadViewsList, "fullLoadViewsList"));
    }

    /**
     * Logs the start of this scheduler, naming its table and the task instance (class name and identity hash).
     */
    @PostConstruct
    public void init() {
        log.info("Starting S4 {} scheduler {}@{}", service.getTableName(), getClass().getSimpleName(),
                Integer.toHexString(System.identityHashCode(this)));
    }

    /**
     * The scheduled tick, registered by {@link DeltaSchedulerTasks}: first 60 seconds after start-up, then
     * {@code delta.scheduler.delay.seconds} seconds after the previous tick ended. Runs {@link #executeDeltaLoad()}
     * when the scheduler is enabled; otherwise does nothing.
     */
    public void getDelta() {
        if (!schedulerEnabled) {
            return;
        }

        executeDeltaLoad();
    }

    /**
     * Runs one delta load (extraction mode {@code D}) of the table through {@link OdpService#tryLoadBatches} and logs
     * a timing line with the row count; does nothing for a table in the full-load views list. A call that finds the
     * table lock held skips the load. A failure is logged at ERROR, not thrown.
     */
    public void executeDeltaLoad() {
        runCatching(log, "delta load of " + service.getTableName(), () -> {
            if (fullLoadViewsList.contains(service.getTableName())) {
                return;
            }

            // a failed load throws into runCatching; a tick that finds the table lock held skips
            callMeasuringRows(() -> service.tryLoadBatches(OdpService.ExtractionMode.D),
                    String.format("Delta load for: %s", service.getTableName()));
        });
    }
}
