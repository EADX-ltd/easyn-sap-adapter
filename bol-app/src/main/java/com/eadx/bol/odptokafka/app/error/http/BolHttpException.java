package com.eadx.bol.odptokafka.app.error.http;

import java.io.Serial;
import lombok.AccessLevel;
import lombok.Getter;
import lombok.experimental.Accessors;
import lombok.experimental.FieldDefaults;
import org.springframework.http.HttpStatus;

/**
 * A failure of a REST request that carries the HTTP status of its answer: {@code ControllerExceptionHandler} answers
 * it with that status and the exception's message as the problem detail, logging a 4xx status at WARN and any other at
 * ERROR.
 */
@Getter
@FieldDefaults(level = AccessLevel.PRIVATE)
@Accessors(chain = true)
public class BolHttpException extends RuntimeException {

    @Serial
    private static final long serialVersionUID = 1L;

    private final HttpStatus httpStatus;
    private final String message;

    /**
     * An exception answered with the given status.
     *
     * @param message    the message of the error body
     * @param httpStatus the status of the answer
     */
    public BolHttpException(String message, HttpStatus httpStatus) {
        super(message);
        this.message = message;
        this.httpStatus = httpStatus;
    }

    /**
     * An exception answered with the given status that keeps the failure behind it.
     *
     * @param message    the message of the error body
     * @param httpStatus the status of the answer
     * @param cause      the failure that led to the answer
     */
    public BolHttpException(String message, HttpStatus httpStatus, Throwable cause) {
        super(message, cause);
        this.message = message;
        this.httpStatus = httpStatus;
    }

    /**
     * A 404 answer.
     *
     * @param message the message of the error body
     * @return the exception to throw
     */
    public static BolHttpException notFound(String message) {
        return new BolHttpException(message, HttpStatus.NOT_FOUND);
    }

    /**
     * A 400 answer.
     *
     * @param message the message of the error body
     * @return the exception to throw
     */
    public static BolHttpException badRequest(String message) {
        return new BolHttpException(message, HttpStatus.BAD_REQUEST);
    }

    /**
     * A 400 answer that keeps the failure behind it.
     *
     * @param message the message of the error body
     * @param cause   the failure that made the request unprocessable
     * @return the exception to throw
     */
    public static BolHttpException badRequest(String message, Throwable cause) {
        return new BolHttpException(message, HttpStatus.BAD_REQUEST, cause);
    }

}
