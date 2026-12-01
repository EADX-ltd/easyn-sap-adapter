package com.eadx.bol.odptokafka.adapter.service.base;

import java.io.Serial;

/**
 * A reset refused because a load of the same table holds the table lock on another thread; the REST layer answers
 * 409, and the caller retries once the load has finished.
 */
public class TableLockedException extends RuntimeException {

    @Serial
    private static final long serialVersionUID = 1L;

    /**
     * Creates the refusal for the busy table.
     *
     * @param tableName the table whose lock a running load holds
     */
    public TableLockedException(String tableName) {
        super("a running load holds the table lock of " + tableName + "; retry when the load has finished");
    }
}
