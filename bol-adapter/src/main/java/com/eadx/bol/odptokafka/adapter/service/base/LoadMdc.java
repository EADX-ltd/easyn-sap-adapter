package com.eadx.bol.odptokafka.adapter.service.base;

import org.slf4j.MDC;

/**
 * The SLF4J MDC of one load: puts the table and, when the load has one, the load id for the duration of a
 * {@link Scope}, so every line logged on the thread carries them. Closing the scope restores the values the keys had
 * before and removes the keys that were absent, so nested scopes leave the outer one intact and the thread is clean
 * after the outermost.
 */
public final class LoadMdc {

    /** The MDC key of the table name. */
    public static final String TABLE = "table";
    /** The MDC key of the load id. */
    public static final String LOAD_ID = "loadId";

    private LoadMdc() {
    }

    /**
     * Opens the MDC scope of a load.
     *
     * @param tableName the table loaded
     * @param loadId    the load id, or {@code null} for a load without one; the key is then left absent
     * @return the scope, to be closed when the load ends
     */
    public static Scope open(String tableName, Long loadId) {
        Scope scope = new Scope(MDC.get(TABLE), MDC.get(LOAD_ID));
        put(TABLE, tableName);
        put(LOAD_ID, loadId == null ? null : loadId.toString());
        return scope;
    }

    private static void put(String key, String value) {
        if (value == null) {
            MDC.remove(key);
        } else {
            MDC.put(key, value);
        }
    }

    /** The MDC values before a load; {@link #close()} puts them back. */
    public static final class Scope implements AutoCloseable {

        private final String previousTable;
        private final String previousLoadId;

        private Scope(String previousTable, String previousLoadId) {
            this.previousTable = previousTable;
            this.previousLoadId = previousLoadId;
        }

        /** Restores the table and load id the thread's MDC held before the scope was opened. */
        @Override
        public void close() {
            put(TABLE, previousTable);
            put(LOAD_ID, previousLoadId);
        }
    }
}
