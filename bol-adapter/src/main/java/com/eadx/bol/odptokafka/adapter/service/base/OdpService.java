package com.eadx.bol.odptokafka.adapter.service.base;

import com.eadx.bol.odptokafka.adapter.common.ViewAware;
import com.fasterxml.jackson.databind.JsonMappingException;

import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;

/**
 * The service of one SAP S/4 table: loads it from SAP over ODP into its Kafka topic under a per-table lock and
 * keeps the counters and pending errors of its loads.
 * {@link AbstractOdpService} implements it; each per-table service binds the type parameters.
 *
 * @param <KEY>  the Avro key type of the table's topic
 * @param <DTO>  the table's ODP row DTO
 * @param <AVRO> the table's Avro value type
 */
public interface OdpService<KEY, DTO, AVRO> extends ViewAware {

    /**
     * Opens an ODP extraction pointer for the table's CDS view with one RFC call and keeps it listed as opened
     * until {@link #closeConnection(String)}; the service's {@code @PreDestroy} closes every pointer still listed.
     *
     * @param extractionMode the SAP extraction mode, {@code F} full or {@code D} delta
     * @return the pointer SAP returned
     * @throws com.eadx.bol.odptokafka.common.exception.BolRuntimeException when the RFC call fails or SAP reports
     *         an error in {@code ET_RETURN}
     */
    String openConnection(String extractionMode);

    /**
     * Resets the table's delta subscription under the table lock, without waiting for it.
     *
     * @throws TableLockedException while a load of this table holds the lock on another thread
     */
    void resetDelta();

    /**
     * Closes an extraction pointer with one RFC call and drops it from the opened list. A blank pointer is skipped
     * with a WARN line; an RFC failure is logged, never thrown, so the call is safe in {@code finally} blocks.
     *
     * @param pointer the pointer {@link #openConnection(String)} returned
     */
    void closeConnection(String pointer);

    /**
     * The name of the table's CDS view, the ODP name the extraction pointers subscribe to.
     *
     * @return the view name the table's view class carries
     */
    String getViewName();

    /**
     * The table's name in the meter tags, the service's log lines and errors, and for the consumers of its records.
     *
     * @return the SAP table name without an {@code NSDM_V_} prefix
     */
    String getTableName();

    /** The load counters of this service; the four counter methods below read and write them. */
    LoadCounters loadCounters();

    /** The records this service sent since the last {@link #resetCounter()}; only the loads add to it. */
    default Long getCounter() {
        return loadCounters().count();
    }

    /** The new record count of the latest replacing ({@code full|delete}) load that turned READY since the last reset, or null. */
    default Long getSnapshotCount() {
        return loadCounters().snapshotCount();
    }

    /** Stores the new record count of a replacing ({@code full|delete}) load that turned READY; the counter stays as it is. */
    default void setSnapshotCount(Long snapshotCount) {
        loadCounters().setSnapshotCount(snapshotCount);
    }

    /** Starts a new reporting window: the counter goes to 0 and the snapshot count to null. */
    default void resetCounter() {
        loadCounters().reset();
    }

    /**
     * Takes the errors recorded since the last call; each error is handed out once.
     *
     * @return the pending errors rendered as one text, or {@link Optional#empty()} when none is pending
     */
    Optional<String> getError();

    /**
     * Records an error for the next {@link #getError()}; a load that fails records its stack trace here. At most 20
     * errors are kept: a newer one pushes out the oldest, and the number pushed out is reported with them.
     *
     * @param error the error text; {@code null} or blank is ignored
     */
    void setError(String error);

    /** Returns the number of rows the load sent; a failed load throws {@link OdpLoadException} with its cause. */
    default long loadBatches(ExtractionMode extractionMode) {
        return loadBatches(extractionMode, null);
    }

    /**
     * Loads like {@link #loadBatches(ExtractionMode)}, waiting for the table lock; {@code loadId} is set under
     * the lock for the rows this load sends and cleared when it ends ({@code null}: the load has no id).
     *
     * @return the number of rows the load sent
     */
    long loadBatches(ExtractionMode extractionMode, Long loadId);

    /**
     * Loads like {@link #loadBatches} when the table lock is free; when another thread holds it, returns
     * empty at once without loading and logs a DEBUG line. A failed load throws {@link OdpLoadException}.
     */
    OptionalLong tryLoadBatches(ExtractionMode extractionMode);

    /**
     * Converts one SAP row into the table's DTO. The row's client column ({@code MANDT}, {@code RCLNT} for
     * {@code ACDOCA}) is filled with the configured SAP client when the row lacks it.
     *
     * @param dataMap the row's values by SAP field name; must be mutable, it receives the client column
     * @return the DTO, converted by the SAP object mapper
     */
    DTO convertToDto(Map<String, String> dataMap) throws JsonMappingException;

    /**
     * Queues a wrapper that the next delta ({@code D}) load of the table runs instead of loading directly; each
     * queued wrapper runs once, in queue order, and full ({@code F}) loads leave the queue as it is.
     *
     * @param loadWrapper the wrapper, handed the load it may run under the table lock
     */
    void addLoadWrapper(OdpLoadWrapper<KEY, DTO, AVRO> loadWrapper);

    /**
     * The record count of the table under one structured condition, validated against the table's fields before any
     * SAP call; a validation failure is a {@link com.eadx.bol.odptokafka.common.exception.BolRuntimeException}.
     */
    Long getSapRecordCount(String field, String operator, String value);

    /**
     * The record count of the whole table in SAP, read with one RFC call ({@code ZGET_TABLE_RECORDS}) without a
     * condition.
     *
     * @return the count SAP exports
     * @throws com.eadx.bol.odptokafka.common.exception.BolRuntimeException wrapping the JCo exception when the RFC
     *         call fails
     */
    Long getSapRecordCount();

    /** The SAP extraction mode of a load: {@code F} a full load, {@code D} a delta load. */
    enum ExtractionMode {
        F, D
    }

    /** Runs inside {@link #loadBatches} under the table lock; {@code load} is the only way it loads the table. */
    @FunctionalInterface
    interface OdpLoadWrapper<KEY, DTO, AVRO> {
        /**
         * Runs the wrapper's work around the table's delta load.
         *
         * @param load the load of the table, valid only while this call runs
         * @return the row count the {@link #loadBatches} call that ran the wrapper returns
         */
        long execute(LockedLoad load);
    }

    /** A load of the table, valid only while the wrapper it was handed to runs under the table lock. */
    @FunctionalInterface
    interface LockedLoad {
        /**
         * Loads the table once from SAP into its topic; each run records its own load meters.
         *
         * @param mode the extraction mode of this run
         * @return the number of rows the run sent
         * @throws OdpLoadException when the load fails; the cause is the failure the load met
         */
        long load(ExtractionMode mode);
    }
}
