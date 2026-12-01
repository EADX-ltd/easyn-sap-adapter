package com.eadx.bol.odptokafka.app.operation;

import com.fasterxml.jackson.annotation.JsonInclude;

/**
 * What a bulk operation did with one table, as the {@code tables} field of an {@link OperationStatus}
 * shows it.
 *
 * @param table  the name of the table
 * @param state  {@link OperationStatus.State#DONE} when the table was handled,
 *               {@link OperationStatus.State#FAILED} when it was not
 * @param reason why the table failed; {@code null}, and so omitted, when it is done
 */
@JsonInclude(JsonInclude.Include.NON_NULL)
public record TableOutcome(String table, OperationStatus.State state, String reason) {

    /**
     * Builds the outcome of a table that was handled.
     *
     * @param table the name of the table
     * @return the table, {@link OperationStatus.State#DONE} and no reason
     */
    public static TableOutcome done(String table) {
        return new TableOutcome(table, OperationStatus.State.DONE, null);
    }

    /**
     * Builds the outcome of a table that failed.
     *
     * @param table  the name of the table
     * @param reason why it failed
     * @return the table, {@link OperationStatus.State#FAILED} and the reason
     */
    public static TableOutcome failed(String table, String reason) {
        return new TableOutcome(table, OperationStatus.State.FAILED, reason);
    }

    /**
     * Renders this outcome as one entry of a bulk operation's failure summary.
     *
     * @return {@code <table> (<reason>)} for a failed table, the table alone for a handled one
     */
    public String summaryLine() {
        return state == OperationStatus.State.FAILED ? table + " (" + reason + ")" : table;
    }
}
