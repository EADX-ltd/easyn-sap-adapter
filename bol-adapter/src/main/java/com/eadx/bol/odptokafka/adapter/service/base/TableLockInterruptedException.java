package com.eadx.bol.odptokafka.adapter.service.base;

import java.io.Serial;

/**
 * A load given up because its thread was interrupted while it waited for the table lock; the lock may have been free
 * or busy, so this is not a {@link TableLockedException}. The thread's interrupt flag is set again before it is thrown.
 */
public class TableLockInterruptedException extends RuntimeException {

    @Serial
    private static final long serialVersionUID = 1L;

    /**
     * Creates the failure for the table whose load was interrupted.
     *
     * @param tableName the table whose load waited for its table lock
     * @param cause     the interruption of the wait
     */
    public TableLockInterruptedException(String tableName, InterruptedException cause) {
        super("the load of " + tableName + " was interrupted while waiting for the table lock", cause);
    }
}
