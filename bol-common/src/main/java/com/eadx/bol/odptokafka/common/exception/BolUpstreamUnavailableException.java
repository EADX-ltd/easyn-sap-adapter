package com.eadx.bol.odptokafka.common.exception;

import java.io.Serial;

/**
 * An upstream system a request depends on (SAP, or another system behind the request) cannot be reached or did not
 * answer in time: HTTP 503.
 */
public class BolUpstreamUnavailableException extends BolRuntimeException {

    @Serial
    private static final long serialVersionUID = 1L;

    /**
     * An unreachable or silent upstream; group and key stay {@code null}.
     *
     * @param message the text returned by {@link #getMessage()}, unchanged
     * @param cause   the connection or timeout failure, or {@code null} when there is none
     */
    public BolUpstreamUnavailableException(String message, Throwable cause) {
        super(message, cause);
    }

}
