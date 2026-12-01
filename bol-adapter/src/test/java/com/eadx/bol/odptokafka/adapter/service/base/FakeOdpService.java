package com.eadx.bol.odptokafka.adapter.service.base;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.concurrent.Callable;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.Supplier;

/**
 * A per-table service for bol-adapter tests that need a table but no SAP load. A hand-written fake of
 * {@link OdpService} instead of a mock:
 * it answers the names and counters the test gives it, records the delta loads and load wrappers it receives,
 * and fails on every method the tests do not use.
 *
 * @param <KEY>  the record key type
 * @param <DTO>  the DTO type
 * @param <AVRO> the Avro type
 */
public class FakeOdpService<KEY, DTO, AVRO> implements OdpService<KEY, DTO, AVRO> {

    private final String table;
    private final LoadCounters counters = new LoadCounters();
    private final List<OdpLoadWrapper<KEY, DTO, AVRO>> loadWrappers = new CopyOnWriteArrayList<>();
    private final List<ExtractionMode> tryLoads = new CopyOnWriteArrayList<>();
    private Callable<String> tableName;
    private OptionalLong tryLoadResult = OptionalLong.of(0L);
    private Supplier<OptionalLong> tryLoad;
    private String description;
    private volatile String error;
    private LoadBatchesAnswer loadBatches;
    private Runnable resetDelta;

    private FakeOdpService(String table) {
        this.table = table;
        this.tableName = () -> table;
    }

    /**
     * A fake whose SAP table, table and view names are all {@code table}.
     *
     * @param table  the table name
     * @param <KEY>  the record key type
     * @param <DTO>  the DTO type
     * @param <AVRO> the Avro type
     * @return the fake
     */
    public static <KEY, DTO, AVRO> FakeOdpService<KEY, DTO, AVRO> named(String table) {
        return new FakeOdpService<>(table);
    }

    /**
     * Answers {@link #getTableName()} from {@code source} on each call; an exception it throws fails the call.
     *
     * @param source the answer
     * @return this fake
     */
    public FakeOdpService<KEY, DTO, AVRO> answeringTableName(Callable<String> source) {
        this.tableName = source;
        return this;
    }

    /**
     * Answers {@code result} to every {@link #tryLoadBatches(ExtractionMode)}.
     *
     * @param result the rows a load reports
     * @return this fake
     */
    public FakeOdpService<KEY, DTO, AVRO> withTryLoadResult(OptionalLong result) {
        this.tryLoadResult = result;
        return this;
    }

    /**
     * Runs {@code load} on every {@link #tryLoadBatches(ExtractionMode)} and answers its result instead of the one set
     * by {@link #withTryLoadResult(OptionalLong)}; an exception it throws fails the call.
     *
     * @param load the load body
     * @return this fake
     */
    public FakeOdpService<KEY, DTO, AVRO> withTryLoad(Supplier<OptionalLong> load) {
        this.tryLoad = load;
        return this;
    }

    /**
     * Answers {@link #loadBatches(ExtractionMode, Long)} with {@code answer}; unset, that call fails as unused.
     *
     * @param answer the load run in place of the SAP load
     * @return this fake
     */
    public FakeOdpService<KEY, DTO, AVRO> withLoadBatches(LoadBatchesAnswer answer) {
        this.loadBatches = answer;
        return this;
    }

    /**
     * Runs {@code reset} on {@link #resetDelta()}; unset, that call fails as unused.
     *
     * @param reset the work run in place of the SAP delta reset
     * @return this fake
     */
    public FakeOdpService<KEY, DTO, AVRO> withResetDelta(Runnable reset) {
        this.resetDelta = reset;
        return this;
    }

    /**
     * Answers {@code text} to {@link #toString()}.
     *
     * @param text the description
     * @return this fake
     */
    public FakeOdpService<KEY, DTO, AVRO> describedAs(String text) {
        this.description = text;
        return this;
    }

    /**
     * The load wrappers added so far, in order.
     *
     * @return the wrappers
     */
    public List<OdpLoadWrapper<KEY, DTO, AVRO>> loadWrappers() {
        return List.copyOf(loadWrappers);
    }

    /**
     * The modes of the {@link #tryLoadBatches(ExtractionMode)} calls so far, in order.
     *
     * @return the modes
     */
    public List<ExtractionMode> tryLoads() {
        return List.copyOf(tryLoads);
    }

    @Override
    public String getSapTableName() {
        return table;
    }

    @Override
    public String getTableName() {
        try {
            return tableName.call();
        } catch (Exception e) {
            throw new IllegalStateException("table name answer failed", e);
        }
    }

    @Override
    public String getViewName() {
        return table;
    }

    @Override
    public Long getCounter() {
        return OdpService.super.getCounter();
    }

    @Override
    public Long getSnapshotCount() {
        return OdpService.super.getSnapshotCount();
    }

    @Override
    public void setSnapshotCount(Long snapshotCount) {
        OdpService.super.setSnapshotCount(snapshotCount);
    }

    @Override
    public void resetCounter() {
        OdpService.super.resetCounter();
    }

    @Override
    public LoadCounters loadCounters() {
        return counters;
    }

    @Override
    public Optional<String> getError() {
        return Optional.ofNullable(error);
    }

    @Override
    public void setError(String error) {
        this.error = error;
    }

    @Override
    public OptionalLong tryLoadBatches(ExtractionMode extractionMode) {
        tryLoads.add(extractionMode);
        return tryLoad == null ? tryLoadResult : tryLoad.get();
    }

    @Override
    public void addLoadWrapper(OdpLoadWrapper<KEY, DTO, AVRO> loadWrapper) {
        loadWrappers.add(loadWrapper);
    }

    @Override
    public String toString() {
        return description == null ? "FakeOdpService[" + table + "]" : description;
    }

    @Override
    public long loadBatches(ExtractionMode extractionMode, Long loadId) {
        if (loadBatches == null) {
            throw unused();
        }
        return loadBatches.load(extractionMode, loadId);
    }

    @Override
    public String openConnection(String extractionMode) {
        throw unused();
    }

    @Override
    public void resetDelta() {
        if (resetDelta == null) {
            throw unused();
        }
        resetDelta.run();
    }

    @Override
    public void closeConnection(String pointer) {
        throw unused();
    }

    @Override
    public DTO convertToDto(Map<String, String> dataMap) {
        throw unused();
    }

    @Override
    public Long getSapRecordCount(String field, String operator, String value) {
        throw unused();
    }

    @Override
    public Long getSapRecordCount() {
        throw unused();
    }

    private static UnsupportedOperationException unused() {
        return new UnsupportedOperationException("not used by the tests that take this fake");
    }

    /** The answer of a fake {@link #loadBatches(ExtractionMode, Long)} call. */
    @FunctionalInterface
    public interface LoadBatchesAnswer {
        /**
         * Runs in place of the SAP load.
         *
         * @param mode   the extraction mode of the call
         * @param loadId the load id of the call, null for a delta load
         * @return the rows the load sent
         */
        long load(ExtractionMode mode, Long loadId);
    }
}
