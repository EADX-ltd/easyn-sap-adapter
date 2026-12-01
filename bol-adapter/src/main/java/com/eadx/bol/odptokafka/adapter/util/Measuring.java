package com.eadx.bol.odptokafka.adapter.util;

import lombok.extern.slf4j.Slf4j;

import java.time.Instant;
import java.util.OptionalLong;
import java.util.function.Supplier;

/**
 * Runs an operation and writes one timing line, {@code Operation <name> took <n> ms}, for it at debug level.
 */
@Slf4j
public final class Measuring {

    private Measuring() {
    }

    /**
     * Runs {@code runnable} and logs how long it took under {@code operationName}.
     *
     * @param runnable      the action to run and time
     * @param operationName the name of the operation in the timing line
     */
    public static void runMeasuring(Runnable runnable, String operationName) {
        long start = Instant.now().toEpochMilli();
        runnable.run();
        log.debug("Operation {} took {} ms", operationName, Instant.now().toEpochMilli() - start);
    }

    /**
     * Times a load that returns the number of rows it sent, or empty when it did not run (for example because
     * its table lock was held), and logs one timing line with the row count when the load ran.
     *
     * @param load          the load to run and time
     * @param operationName the name of the operation in the timing line
     * @return the result of {@code load}: the row count, or empty when the load did not run
     */
    public static OptionalLong callMeasuringRows(Supplier<OptionalLong> load, String operationName) {
        long start = Instant.now().toEpochMilli();
        OptionalLong rows = load.get();
        if (rows.isPresent()) {
            log.debug("Operation {} took {} ms, {} rows", operationName, Instant.now().toEpochMilli() - start,
                    rows.getAsLong());
        }
        return rows;
    }
}
