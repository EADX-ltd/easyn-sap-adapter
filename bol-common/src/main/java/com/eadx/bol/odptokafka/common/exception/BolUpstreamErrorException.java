package com.eadx.bol.odptokafka.common.exception;

import java.io.Serial;

/** An upstream system (SAP) answered with an error of its own: HTTP 502. */
public class BolUpstreamErrorException extends BolRuntimeException {

    @Serial
    private static final long serialVersionUID = 1L;

    /**
     * An error SAP reported. The message becomes {@code SAP error group <group> key <key>: <message>}; group and key are
     * also kept for {@code getGroup()} and {@code getKey()}.
     *
     * @param message SAP's error text
     * @param group   SAP's error group
     * @param key     SAP's error key
     * @param cause   the exception the SAP call threw, or {@code null}
     */
    public BolUpstreamErrorException(String message, String group, String key, Throwable cause) {
        super(message, group, key, cause);
    }

}
