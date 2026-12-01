package com.eadx.bol.odptokafka.common.util;

import lombok.RequiredArgsConstructor;

import java.util.Objects;
import java.util.function.Consumer;
import java.util.function.Predicate;
import java.util.function.Supplier;

/**
 * A small fluent condition: {@code value(x).matches(p).then(a).otherwise(b)} runs {@code a} on {@code x} when
 * {@code p} holds and {@code b} otherwise; {@code thenThrow} throws when the predicate holds.
 */
public final class Conditions {

    private Conditions() {
    }

    /**
     * Starts a condition on the given value.
     *
     * @param value the value the predicate and the actions receive
     * @param <T>   the value type
     * @return the source to attach a predicate to
     */
    public static <T> Source<T> value(T value) {
        return new Source<>(() -> value);
    }

    /**
     * The value of a condition before a predicate is attached.
     *
     * @param <T> the value type
     */
    @RequiredArgsConstructor
    public static class Source<T> {
        private final Supplier<T> supplier;

        /**
         * Evaluates the predicate on the value; the actions that follow run when it holds.
         *
         * @param predicate the predicate to test the value with
         * @return the executor of the action for a matching value
         */
        public SuccessExecutor<T> matches(Predicate<T> predicate) {
            Objects.requireNonNull(predicate);
            return new SuccessExecutor<>(supplier, predicate);
        }

        /**
         * Evaluates the negated predicate on the value; the actions that follow run when the predicate fails.
         *
         * @param predicate the predicate whose failure selects the action
         * @return the executor of the action for a value that does not match
         */
        public SuccessExecutor<T> notMatches(Predicate<T> predicate) {
            Objects.requireNonNull(predicate);
            return new SuccessExecutor<>(supplier, predicate.negate());
        }
    }

    /**
     * Holds the evaluated predicate and runs the action for the matching case.
     *
     * @param <T> the value type
     */
    public static class SuccessExecutor<T> {
        private final Supplier<T> supplier;
        private final boolean evaluation;

        /**
         * Evaluates the predicate on the supplied value once.
         *
         * @param supplier  supplies the value
         * @param predicate the predicate to test the value with
         */
        public SuccessExecutor(Supplier<T> supplier, Predicate<T> predicate) {
            this.supplier = supplier;
            this.evaluation = predicate.test(supplier.get());
        }

        /**
         * Passes the value to the consumer when the predicate held.
         *
         * @param consumer the action for the matching case
         * @return the executor of the action for the other case
         */
        public OtherwiseExecutor<T> then(Consumer<T> consumer) {
            Objects.requireNonNull(consumer);

            if (evaluation) {
                consumer.accept(supplier.get());
            }

            return new OtherwiseExecutor<>(evaluation, supplier);
        }

        /**
         * Throws the supplied exception when the predicate held.
         *
         * @param exceptionSupplier supplies the exception to throw
         * @param <E>               the exception type
         */
        public <E extends RuntimeException> void thenThrow(Supplier<E> exceptionSupplier) {
            Objects.requireNonNull(exceptionSupplier);

            if (evaluation) {
                throw exceptionSupplier.get();
            }
        }

    }

    /**
     * Runs the action for the case where the predicate did not hold.
     *
     * @param <T> the value type
     */
    @RequiredArgsConstructor
    public static class OtherwiseExecutor<T> {
        private final boolean evaluation;
        private final Supplier<T> supplier;

        /**
         * Passes the value to the consumer when the predicate did not hold.
         *
         * @param consumer the action for the other case
         */
        public void otherwise(Consumer<T> consumer) {
            Objects.requireNonNull(consumer);

            if (!evaluation) {
                consumer.accept(supplier.get());
            }
        }
    }
}
