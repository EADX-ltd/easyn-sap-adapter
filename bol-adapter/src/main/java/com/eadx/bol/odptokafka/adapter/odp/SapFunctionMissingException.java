package com.eadx.bol.odptokafka.adapter.odp;

import com.eadx.bol.odptokafka.common.exception.BolRuntimeException;

/**
 * A function module the product calls is not in SAP's repository. It is a {@link BolRuntimeException}, so every handler
 * of that type treats it as before; callers that report per-table failures can tell it apart from other runtime errors.
 */
public class SapFunctionMissingException extends BolRuntimeException {

    private static final long serialVersionUID = 1L;

    /**
     * A missing function module, without cause.
     *
     * @param message the text naming the module and the table, returned by {@link #getMessage()} unchanged
     */
    public SapFunctionMissingException(String message) {
        super(message, null);
    }
}
