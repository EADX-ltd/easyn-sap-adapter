package com.eadx.bol.odptokafka.app.error.http;

import com.eadx.bol.odptokafka.common.exception.BolRuntimeConditionException;
import com.eadx.bol.odptokafka.common.exception.BolRuntimeException;
import com.eadx.bol.odptokafka.common.exception.BolUpstreamErrorException;
import com.eadx.bol.odptokafka.common.exception.BolUpstreamUnavailableException;
import com.eadx.bol.odptokafka.common.exception.BolValidationException;
import com.eadx.bol.odptokafka.adapter.service.base.RecordNotFoundException;
import com.eadx.bol.odptokafka.adapter.service.base.TableLockedException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.validation.ConstraintViolation;
import jakarta.validation.ConstraintViolationException;
import jakarta.validation.Path;
import lombok.extern.slf4j.Slf4j;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.HttpStatusCode;
import org.springframework.http.ProblemDetail;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.MissingServletRequestParameterException;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;
import org.springframework.web.context.request.ServletWebRequest;
import org.springframework.web.context.request.WebRequest;
import org.springframework.web.method.annotation.HandlerMethodValidationException;
import org.springframework.web.method.annotation.MethodArgumentTypeMismatchException;
import org.springframework.web.multipart.MultipartException;
import org.springframework.web.multipart.support.MissingServletRequestPartException;
import org.springframework.web.servlet.mvc.method.annotation.ResponseEntityExceptionHandler;

import java.net.URI;
import java.util.Set;
import java.util.TreeSet;

/**
 * Maps every error of the REST API to an RFC 9457 {@link ProblemDetail} body ({@code type}, {@code title},
 * {@code status}, {@code detail}, {@code instance}) with the extra property {@code message}, equal to
 * {@code detail}, and for a parameter or part error the property {@code parameter} naming it. Request errors
 * the framework raises (missing, mistyped or unreadable parameter or part, unmapped path, unacceptable media
 * type, unsupported method, oversize upload) take their 4xx from {@link ResponseEntityExceptionHandler}; the
 * product exceptions and a {@link ConstraintViolationException} (400 naming the parameters, quoting no value)
 * take theirs here. A 500 answers the fixed text {@value #UNEXPECTED_ERROR} and the cause
 * goes to the log only.
 */
@RestControllerAdvice
@Slf4j
public class ControllerExceptionHandler extends ResponseEntityExceptionHandler {

    private static final String UNEXPECTED_ERROR = "Unexpected error";
    private static final String MULTIPART_UNREADABLE = "The multipart request could not be read";
    private static final String MESSAGE = "message";
    private static final String PARAMETER = "parameter";
    private static final String INVALID_PARAMETER = "Invalid value for parameter ";
    private static final String INVALID_REQUEST_PARAMETER = "Invalid request parameter";

    /**
     * A product-raised HTTP error: its own status and message. A 4xx is the caller's mistake (WARN, no stack),
     * anything else ERROR.
     *
     * @param ex      the exception carrying status and message
     * @param request the failed request
     * @return the problem body with the exception's status
     */
    @ExceptionHandler(BolHttpException.class)
    public ResponseEntity<ProblemDetail> resourceBolException(BolHttpException ex, HttpServletRequest request) {
        if (ex.getHttpStatus().is4xxClientError()) {
            log.warn("BolHttpException handler: {}", ex.getMessage());
        } else {
            log.error("BolHttpException handler error", ex);
        }
        return problem(ex.getHttpStatus(), ex.getMessage(), request);
    }

    /**
     * Any other server-side failure, the {@code Execution} wrappers included: 500 with a fixed text.
     *
     * @param ex      the failure, logged only
     * @param request the failed request
     * @return 500 with the fixed text {@value #UNEXPECTED_ERROR}
     */
    @ExceptionHandler(BolRuntimeException.class)
    public ResponseEntity<ProblemDetail> serverError(BolRuntimeException ex, HttpServletRequest request) {
        log.error("BolRuntimeException handler error", ex);
        return problem(HttpStatus.INTERNAL_SERVER_ERROR, UNEXPECTED_ERROR, request);
    }

    /**
     * A read of a record key the table does not hold: 404.
     *
     * @param ex      the exception naming the key
     * @param request the failed request
     * @return 404 with the exception's message
     */
    @ExceptionHandler(RecordNotFoundException.class)
    public ResponseEntity<ProblemDetail> recordNotFound(RecordNotFoundException ex, HttpServletRequest request) {
        return problem(HttpStatus.NOT_FOUND, ex.getMessage(), request);
    }

    /**
     * A reset while a load of the same table holds the table lock: 409, the caller retries after the load.
     *
     * @param ex      the exception naming the table
     * @param request the failed request
     * @return 409 with the exception's message
     */
    @ExceptionHandler(TableLockedException.class)
    public ResponseEntity<ProblemDetail> tableLockedException(TableLockedException ex, HttpServletRequest request) {
        log.warn("TableLockedException handler: {}", ex.getMessage());
        return problem(HttpStatus.CONFLICT, ex.getMessage(), request);
    }

    /**
     * An upstream system such as SAP cannot be reached (retries exhausted, pool failure): 503.
     *
     * @param ex      the exception describing the upstream failure
     * @param request the failed request
     * @return 503 with the exception's message
     */
    @ExceptionHandler(BolUpstreamUnavailableException.class)
    public ResponseEntity<ProblemDetail> upstreamUnavailableException(BolUpstreamUnavailableException ex,
                                                                      HttpServletRequest request) {
        log.error("BolUpstreamUnavailableException handler error", ex);
        return problem(HttpStatus.SERVICE_UNAVAILABLE, ex.getMessage(), request);
    }

    /**
     * An error SAP reported: 502.
     *
     * @param ex      the exception carrying SAP's error
     * @param request the failed request
     * @return 502 with the exception's message
     */
    @ExceptionHandler(BolUpstreamErrorException.class)
    public ResponseEntity<ProblemDetail> upstreamErrorException(BolUpstreamErrorException ex,
                                                                HttpServletRequest request) {
        log.error("BolUpstreamErrorException handler error", ex);
        return problem(HttpStatus.BAD_GATEWAY, ex.getMessage(), request);
    }

    /**
     * A request value the product rejects: 400.
     *
     * @param ex      the exception naming the rejected value
     * @param request the failed request
     * @return 400 with the exception's message
     */
    @ExceptionHandler(BolValidationException.class)
    public ResponseEntity<ProblemDetail> validationException(BolValidationException ex, HttpServletRequest request) {
        log.warn("BolValidationException handler: {}", ex.getMessage(), ex);
        return problem(HttpStatus.BAD_REQUEST, ex.getMessage(), request);
    }

    /**
     * Thrown while a failure condition such as the SAP connection is set, so the upstream is known to be down: 503.
     *
     * @param ex      the exception naming the condition
     * @param request the failed request
     * @return 503 with the exception's message
     */
    @ExceptionHandler(BolRuntimeConditionException.class)
    public ResponseEntity<ProblemDetail> resourceBolConditionException(BolRuntimeConditionException ex,
                                                                       HttpServletRequest request) {
        log.error("BolRuntimeConditionException handler error", ex);
        return problem(HttpStatus.SERVICE_UNAVAILABLE, ex.getMessage(), request);
    }

    /**
     * A multipart request the container could not read: 400 with a fixed text, because the exception's
     * message is container text. An oversize upload is the base class's 413.
     *
     * @param ex      the container's exception, logged only
     * @param request the failed request
     * @return 400 with the fixed text {@value #MULTIPART_UNREADABLE}
     */
    @ExceptionHandler(MultipartException.class)
    public ResponseEntity<ProblemDetail> handleMultipartException(MultipartException ex, HttpServletRequest request) {
        log.warn("MultipartException handler: {}", ex.getMessage());
        return problem(HttpStatus.BAD_REQUEST, MULTIPART_UNREADABLE, request);
    }

    /**
     * A constraint violation on method parameters: 400 naming the parameters, never their values, because a
     * constraint message can interpolate the rejected value. The names are the leaf nodes of the violations'
     * property paths, distinct and sorted, joined with ", "; they are the detail's subject and the
     * {@code parameter} property. An exception without violations answers {@value #INVALID_REQUEST_PARAMETER}
     * and no {@code parameter}. The caller's mistake: WARN with the names only, no stack.
     *
     * @param ex      the validator's exception, whose messages are neither logged nor answered
     * @param request the failed request
     * @return 400, names only, no value
     */
    @ExceptionHandler(ConstraintViolationException.class)
    public ResponseEntity<ProblemDetail> handleConstraintViolation(ConstraintViolationException ex,
                                                                   HttpServletRequest request) {
        String names = violatedParameterNames(ex);
        log.warn("ConstraintViolationException handler: invalid parameter {}", names);
        if (names.isEmpty()) {
            return problem(HttpStatus.BAD_REQUEST, INVALID_REQUEST_PARAMETER, request);
        }
        ProblemDetail problem = problemDetail(HttpStatus.BAD_REQUEST, INVALID_PARAMETER + names, request);
        problem.setProperty(PARAMETER, names);
        return ResponseEntity.status(HttpStatus.BAD_REQUEST).body(problem);
    }

    /**
     * Any exception no other handler maps: 500 with a fixed text.
     *
     * @param ex      the failure, logged only
     * @param request the failed request
     * @return 500 with the fixed text {@value #UNEXPECTED_ERROR}
     */
    @ExceptionHandler(Exception.class)
    public ResponseEntity<ProblemDetail> unexpectedError(Exception ex, HttpServletRequest request) {
        log.error("Exception handler error", ex);
        return problem(HttpStatus.INTERNAL_SERVER_ERROR, UNEXPECTED_ERROR, request);
    }

    /**
     * Completes the base class's problem body for a framework request error: {@code instance} is the request
     * URI, {@code message} repeats {@code detail}, and {@code parameter} names a missing, mistyped or
     * invalid parameter or part; for an invalid or mistyped parameter the detail names it and quotes no value.
     * A 4xx is the caller's mistake (WARN, no stack), anything else ERROR.
     *
     * @param ex         the framework exception
     * @param body       the body the base class built, a {@link ProblemDetail} for the mapped exceptions
     * @param headers    the response headers
     * @param statusCode the status the base class chose
     * @param request    the failed request
     * @return the base class's response with the completed body
     */
    @Override
    protected ResponseEntity<Object> handleExceptionInternal(Exception ex, Object body, HttpHeaders headers,
                                                             HttpStatusCode statusCode, WebRequest request) {
        if (statusCode.is4xxClientError()) {
            log.warn("{} handler: {}", ex.getClass().getSimpleName(), ex.getMessage());
        } else {
            log.error("{} handler error", ex.getClass().getSimpleName(), ex);
        }
        ResponseEntity<Object> response = super.handleExceptionInternal(ex, body, headers, statusCode, request);
        if (response != null && response.getBody() instanceof ProblemDetail problem) {
            if (request instanceof ServletWebRequest servletRequest) {
                problem.setInstance(URI.create(servletRequest.getRequest().getRequestURI()));
            }
            String parameter = parameterName(ex);
            if (parameter != null && (ex instanceof HandlerMethodValidationException
                    || ex instanceof MethodArgumentTypeMismatchException)) {
                problem.setDetail(INVALID_PARAMETER + parameter);
            }
            problem.setProperty(MESSAGE, problem.getDetail() != null ? problem.getDetail() : problem.getTitle());
            if (parameter != null) {
                problem.setProperty(PARAMETER, parameter);
            }
        }
        return response;
    }

    private static String violatedParameterNames(ConstraintViolationException ex) {
        Set<String> names = new TreeSet<>();
        if (ex.getConstraintViolations() != null) {
            for (ConstraintViolation<?> violation : ex.getConstraintViolations()) {
                String leaf = null;
                for (Path.Node node : violation.getPropertyPath()) {
                    leaf = node.getName();
                }
                if (leaf != null) {
                    names.add(leaf);
                }
            }
        }
        return String.join(", ", names);
    }

    private static String parameterName(Exception ex) {
        if (ex instanceof MissingServletRequestParameterException missing) {
            return missing.getParameterName();
        }
        if (ex instanceof MethodArgumentTypeMismatchException mismatch) {
            return mismatch.getName();
        }
        if (ex instanceof MissingServletRequestPartException missingPart) {
            return missingPart.getRequestPartName();
        }
        if (ex instanceof HandlerMethodValidationException invalid && !invalid.getAllValidationResults().isEmpty()) {
            return invalid.getAllValidationResults().get(0).getMethodParameter().getParameterName();
        }
        return null;
    }

    /**
     * The answer of a failed request: the status and a problem body with the detail, its instance the request's
     * path. Every handler of this advice answers through it.
     *
     * @param status  the answer's status
     * @param detail  the problem's detail
     * @param request the failed request
     * @return the answer with its problem body
     */
    public static ResponseEntity<ProblemDetail> problem(HttpStatusCode status, String detail,
                                                        HttpServletRequest request) {
        return ResponseEntity.status(status).body(problemDetail(status, detail, request));
    }

    private static ProblemDetail problemDetail(HttpStatusCode status, String detail, HttpServletRequest request) {
        ProblemDetail problem = ProblemDetail.forStatusAndDetail(status, detail);
        problem.setInstance(URI.create(request.getRequestURI()));
        problem.setProperty(MESSAGE, detail);
        return problem;
    }
}
