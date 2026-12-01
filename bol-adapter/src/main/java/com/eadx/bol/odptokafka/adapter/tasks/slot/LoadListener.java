package com.eadx.bol.odptokafka.adapter.tasks.slot;

import java.util.Set;

/**
 * Is called around every load an S4 slot runs, a full load and a delta load alike. The listener is told that a load
 * starts and returns the {@link LoadObservation} that hears how it ended.
 */
@FunctionalInterface
public interface LoadListener {

    /** A listener that does nothing: every load runs as it would without a listener. */
    LoadListener NONE = start -> LoadObservation.NONE;

    /**
     * Called before a slot load starts. A throw from this method aborts the load: nothing is loaded, the returned
     * observation is never called, and the exception reaches the caller of the load.
     *
     * @param start what is about to be loaded
     * @return the observation told how the load ended; {@link LoadObservation#NONE} to ignore it
     */
    LoadObservation loadStarting(LoadStart start);

    /**
     * The operation words of a slot task-list entry, besides {@code delta} and {@code full}, this listener handles. An
     * entry with a word no listener registers fails start-up; such a word of an entry reaches the listener in
     * {@link LoadStart#operationWords()}.
     *
     * @return the words this listener registers; none by default
     */
    default Set<String> operationWords() {
        return Set.of();
    }
}
