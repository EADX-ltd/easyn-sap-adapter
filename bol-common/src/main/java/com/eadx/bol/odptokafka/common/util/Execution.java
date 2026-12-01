package com.eadx.bol.odptokafka.common.util;

import com.eadx.bol.odptokafka.common.exception.BolRuntimeException;
import org.apache.commons.lang3.exception.ExceptionUtils;
import org.slf4j.Logger;
import org.slf4j.event.Level;

import java.util.concurrent.Callable;
import java.util.function.Function;
import java.util.function.Supplier;

/**
 * Error-wrapping helpers: run or call an action and either log its failure under an operation label on the caller's
 * logger ({@code runCatching}, {@code callCatching}) or pass the failure on as an unchecked exception
 * ({@code callThrowing}).
 */
public final class Execution {

    private Execution() {
    }

    /**
     * Runs the action and logs a failure on the caller's logger at ERROR with the operation label and the exception
     * as cause.
     *
     * @param logger    the caller's logger, which the failure is logged under
     * @param operation what the action does, naming the table where the caller has one
     * @param runnable  the action to run
     */
    public static void runCatching(Logger logger, String operation, ThrowingRunnable runnable) {
        runCatching(logger, operation, runnable, Level.ERROR, ExceptionUtils::getMessage);
    }

    /**
     * Runs the action and logs a failure on the caller's logger at the given level with the operation label, the
     * extracted message and the exception as cause.
     *
     * @param logger           the caller's logger, which the failure is logged under
     * @param operation        what the action does, naming the table where the caller has one
     * @param runnable         the action to run
     * @param level            the level the failure is logged at
     * @param messageExtractor turns the failure into the text logged after the label
     */
    public static void runCatching(Logger logger, String operation, ThrowingRunnable runnable, Level level,
                                   Function<Throwable, String> messageExtractor) {
        try {
            runnable.run();
        } catch (Exception e) {
            logFailure(logger, level, operation, messageExtractor.apply(e), e);
        }
    }

    /**
     * Calls the action and, on failure, logs on the caller's logger at ERROR with the operation label and the
     * exception as cause and returns the fallback.
     *
     * @param logger               the caller's logger, which the failure is logged under
     * @param operation            what the action does, naming the table where the caller has one
     * @param callable             the action to call
     * @param onErrorValueSupplier supplies the value returned on failure
     * @param <T>                  the result type
     * @return the action's result, or the fallback on failure
     */
    public static <T> T callCatching(Logger logger, String operation, Callable<T> callable,
                                     Supplier<T> onErrorValueSupplier) {
        return callCatchingInternal(logger, operation, callable, onErrorValueSupplier, Level.ERROR);
    }

    /**
     * Calls the action and, on failure, logs on the caller's logger at the given level with the operation label and
     * the exception as cause and returns the fallback.
     *
     * @param logger               the caller's logger, which the failure is logged under
     * @param operation            what the action does, naming the table where the caller has one
     * @param callable             the action to call
     * @param onErrorValueSupplier supplies the value returned on failure
     * @param level                the level the failure is logged at
     * @param <T>                  the result type
     * @return the action's result, or the fallback on failure
     */
    public static <T> T callCatching(Logger logger, String operation, Callable<T> callable,
                                     Supplier<T> onErrorValueSupplier, Level level) {
        return callCatchingInternal(logger, operation, callable, onErrorValueSupplier, level);
    }

    private static <T> T callCatchingInternal(Logger logger, String operation, Callable<T> callable,
                                              Supplier<T> onErrorValueSupplier, Level level) {
        try {
            return callable.call();
        } catch (Exception e) {
            logFailure(logger, level, operation, ExceptionUtils.getMessage(e), e);
            return onErrorValueSupplier.get();
        }
    }

    private static void logFailure(Logger logger, Level level, String operation, String message, Exception cause) {
        logger.atLevel(level).setCause(cause).log("{} failed: {}", operation, message);
    }

    /**
     * Calls the action and passes a failure on without logging it: the boundary that handles the failure logs it.
     * A runtime exception (and an {@link Error}) is rethrown as the same instance; a checked exception is wrapped in
     * a {@link BolRuntimeException} carrying its message and the exception as cause.
     *
     * @param callable the action to call
     * @param <T>      the result type
     * @return the action's result
     * @throws BolRuntimeException wrapping a checked exception thrown by the action
     */
    public static <T> T callThrowing(Callable<T> callable) {
        try {
            return callable.call();
        } catch (RuntimeException e) {
            throw e;
        } catch (Exception e) {
            throw new BolRuntimeException(ExceptionUtils.getMessage(e), e);
        }
    }

}
