package com.eadx.bol.odptokafka.adapter.tasks.slot;

/**
 * Watches one slot load that a {@link LoadListener} was told about: it hears how the load ended, either with the rows
 * it sent or with the failure it raised. Exactly one of the two methods is called, once.
 */
public interface LoadObservation {

    /** An observation that does nothing when the load ends. */
    LoadObservation NONE = new LoadObservation() {
    };

    /**
     * Called when the load returned normally. Does nothing by default.
     *
     * @param rowsSent the number of rows the load sent
     */
    default void loadReturned(long rowsSent) {
    }

    /**
     * Called when the load failed, before the failure is rethrown to the caller of the load. Does nothing by default.
     *
     * @param cause the failure the load raised
     */
    default void loadFailed(RuntimeException cause) {
    }
}
