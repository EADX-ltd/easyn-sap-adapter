package com.eadx.bol.odptokafka.adapter.service.base;

import java.io.Serial;

/** A load of one table that failed; the cause is the failure the load met. */
public class OdpLoadException extends RuntimeException {

    @Serial
    private static final long serialVersionUID = 1L;

    /**
     * Builds the exception with the message {@code load of <table> failed}.
     *
     * @param tableName the table whose load failed
     * @param cause     the failure the load met
     */
    public OdpLoadException(String tableName, Throwable cause) {
        super("load of " + tableName + " failed", cause);
    }
}
