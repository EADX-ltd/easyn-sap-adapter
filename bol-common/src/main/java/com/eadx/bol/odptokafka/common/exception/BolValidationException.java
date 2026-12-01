package com.eadx.bol.odptokafka.common.exception;

import java.io.Serial;

/** A request value failed validation: HTTP 400. */
public class BolValidationException extends BolRuntimeException {

    @Serial
    private static final long serialVersionUID = 1L;

    /**
     * A rejected request value, with no cause.
     *
     * @param message the text returned by {@link #getMessage()}, unchanged; group and key stay {@code null}
     */
    public BolValidationException(String message) {
        super(message, null);
    }

}
