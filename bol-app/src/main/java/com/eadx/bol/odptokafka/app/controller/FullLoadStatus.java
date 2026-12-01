package com.eadx.bol.odptokafka.app.controller;

import com.fasterxml.jackson.annotation.JsonInclude;

/**
 * The state of one full load requested over REST, as the REST answers show it: {@code records} is
 * set only when the load is {@link State#DONE}, {@code cause} only when it is {@link State#FAILED}.
 *
 * @param id      the id the load was accepted under
 * @param table   the table the load extracts
 * @param state   where the load stands
 * @param records the number of records the load extracted, for a finished load
 * @param cause   the message of the exception the load failed with, for a failed load
 */
@JsonInclude(JsonInclude.Include.NON_NULL)
public record FullLoadStatus(String id, String table, State state, Long records, String cause) {

    /** Where a full load stands. */
    public enum State {
        /** Accepted and waiting for a free thread of the full-load pool. */
        QUEUED,
        /** Running on a thread of the full-load pool. */
        RUNNING,
        /** Finished; {@code records} holds the record count. */
        DONE,
        /** Ended with an exception or dropped; {@code cause} holds the message. */
        FAILED
    }
}
