package com.eadx.bol.odptokafka.app.controller;

import com.eadx.bol.odptokafka.app.operation.OperationStatus;
import com.eadx.bol.odptokafka.app.operation.TableOutcome;

import java.util.List;

/**
 * What the work of a background operation reports when it returns: a one-line summary and, for an
 * operation over tables, the outcome of each table. A result with any failed table makes the run end
 * {@link OperationStatus.State#FAILED} with the summary as its cause.
 *
 * @param summary the summary of the run (for example {@code "2 tables reset"})
 * @param tables  the outcome of every table the run handled; {@code null} for an operation without tables
 */
public record OperationResult(String summary, List<TableOutcome> tables) {

    /**
     * Copies the table list, so a later change of the caller's list does not reach the stored status.
     *
     * @param summary the summary of the run
     * @param tables  the outcome of every table, or {@code null}
     */
    public OperationResult {
        tables = tables == null ? null : List.copyOf(tables);
    }

    /**
     * Tells whether any table failed.
     *
     * @return {@code true} when {@code tables} holds a failed entry
     */
    public boolean anyFailed() {
        return tables != null && tables.stream().anyMatch(table -> table.state() == OperationStatus.State.FAILED);
    }
}
