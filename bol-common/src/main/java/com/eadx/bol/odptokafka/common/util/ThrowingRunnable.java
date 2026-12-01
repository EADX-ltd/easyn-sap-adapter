package com.eadx.bol.odptokafka.common.util;

/**
 * An action without a result that may throw a checked exception, run by {@link Execution#runCatching} which catches
 * and logs whatever {@link Exception} it throws.
 */
@FunctionalInterface
public interface ThrowingRunnable {
    /**
     * Runs the action once.
     *
     * @throws Exception any failure of the action; the caller decides whether it is logged, wrapped or rethrown
     */
    void run() throws Exception;
}
