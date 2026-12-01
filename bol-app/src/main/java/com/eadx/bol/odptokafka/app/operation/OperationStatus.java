package com.eadx.bol.odptokafka.app.operation;

import com.fasterxml.jackson.annotation.JsonInclude;

import java.util.List;

/**
 * The state of one background operation requested over REST, as the REST answers show it:
 * {@code outcome} is set only when the run is {@link State#DONE}, {@code cause} only when it is
 * {@link State#FAILED}. An operation over tables lists each table it handled in {@code tables}; it ends
 * DONE only when every table is DONE.
 *
 * @param id        the id the run was accepted under
 * @param operation the name of the operation; at most one run per name is queued or running
 * @param state     where the run stands
 * @param outcome   the outcome the operation reported, for a finished run
 * @param cause     the message of the exception the run failed with, or the summary naming each failed
 *                  table, for a failed run
 * @param tables    the outcome of every table the finished run handled; {@code null}, and so omitted,
 *                  for an operation without tables, a run not yet finished or a run that threw
 */
@JsonInclude(JsonInclude.Include.NON_NULL)
public record OperationStatus(String id, String operation, State state, String outcome, String cause,
                              List<TableOutcome> tables) {

    /** Where a background operation stands. */
    public enum State {
        /** Accepted and waiting for a free thread of the operation pool. */
        QUEUED,
        /** Running on a thread of the operation pool. */
        RUNNING,
        /** Finished; {@code outcome} holds what the operation reported. */
        DONE,
        /** Ended with an exception or dropped; {@code cause} holds the message. */
        FAILED
    }
}
