package com.eadx.bol.odptokafka.app.controller.response;

import com.eadx.bol.odptokafka.adapter.odp.SapFunctionMissingException;
import com.eadx.bol.odptokafka.adapter.odp.TableViewFailure;
import com.eadx.bol.odptokafka.common.exception.BolRuntimeConditionException;
import com.eadx.bol.odptokafka.common.exception.BolUpstreamErrorException;
import com.eadx.bol.odptokafka.common.exception.BolUpstreamUnavailableException;

/**
 * One table whose SAP call failed while all views were listed, as the REST API answers it.
 *
 * @param tableName the table whose call failed
 * @param kind      what kind of failure it was
 * @param message   the failure's message: the exception's own message for
 *                  {@link Kind#SAP_ERROR}, {@link Kind#SAP_UNREACHABLE} and {@link Kind#MISSING_FUNCTION_MODULE},
 *                  the fixed {@code Unexpected error} for {@link Kind#OTHER}; for
 *                  {@link Kind#MISSING_FUNCTION_MODULE} this differs from {@code ControllerExceptionHandler},
 *                  which answers {@code Unexpected error}
 */
public record ViewFailureResponse(String tableName, Kind kind, String message) {

    /** The text answered for an unexpected failure; the same text {@code ControllerExceptionHandler} answers on 500. */
    static final String UNEXPECTED_ERROR = "Unexpected error";

    /** The kind of a table's failure, mirroring the status the exception handler gives its exception. */
    public enum Kind {
        /** SAP answered the call with an error ({@code BolUpstreamErrorException}, 502 on its own). */
        SAP_ERROR,
        /** SAP could not be reached ({@code BolRuntimeConditionException} or {@code BolUpstreamUnavailableException}, 503). */
        SAP_UNREACHABLE,
        /** SAP lacks the function module the call needs ({@code SapFunctionMissingException}, 500). */
        MISSING_FUNCTION_MODULE,
        /** Any other failure (500). */
        OTHER
    }

    /**
     * Classifies a table's failure by the type of its exception.
     *
     * @param failure the table and the exception its call threw
     * @return the response naming the table, the kind and the message
     */
    public static ViewFailureResponse from(TableViewFailure failure) {
        RuntimeException error = failure.error();
        Kind kind;
        if (error instanceof BolUpstreamErrorException) {
            kind = Kind.SAP_ERROR;
        } else if (error instanceof BolRuntimeConditionException || error instanceof BolUpstreamUnavailableException) {
            kind = Kind.SAP_UNREACHABLE;
        } else if (error instanceof SapFunctionMissingException) {
            kind = Kind.MISSING_FUNCTION_MODULE;
        } else {
            kind = Kind.OTHER;
        }
        String message = kind == Kind.OTHER ? UNEXPECTED_ERROR : error.getMessage();
        return new ViewFailureResponse(failure.tableName(), kind, message);
    }
}
