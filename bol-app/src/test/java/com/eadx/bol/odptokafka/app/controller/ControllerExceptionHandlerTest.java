package com.eadx.bol.odptokafka.app.controller;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import com.eadx.bol.odptokafka.common.exception.BolRuntimeConditionException;
import com.eadx.bol.odptokafka.common.exception.BolRuntimeException;
import com.eadx.bol.odptokafka.common.exception.BolUpstreamUnavailableException;
import com.eadx.bol.odptokafka.common.exception.BolValidationException;
import com.eadx.bol.odptokafka.adapter.retry.SapRecoveryCallback;
import com.eadx.bol.odptokafka.adapter.service.base.TableLockedException;
import com.eadx.bol.odptokafka.app.error.http.BolHttpException;
import com.eadx.bol.odptokafka.app.error.http.ControllerExceptionHandler;
import jakarta.validation.ConstraintViolation;
import jakarta.validation.ConstraintViolationException;
import jakarta.validation.Validation;
import jakarta.validation.Valid;
import jakarta.validation.ValidatorFactory;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.Size;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.slf4j.LoggerFactory;
import org.springframework.context.annotation.Import;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.retry.context.RetryContextSupport;
import org.springframework.test.web.servlet.ResultActions;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.multipart.MultipartException;

import java.lang.reflect.Method;
import java.util.Set;

import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.not;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.content;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

/**
 * L5-04: the error handler maps each product exception to its HTTP status and an RFC 9457
 * {@code ProblemDetail} body whose {@code detail} and {@code message} carry the same text; a 500 body
 * carries a fixed text and none of the thrown message. The first case reaches the exception for real through an unknown
 * table name; the malformed-body and bean-validation cases send a real request body to the test-only
 * {@link BodyProbe}; the others are thrown by the SAP connector double behind {@code GET /api/odp/views}.
 */
@Import(ControllerExceptionHandlerTest.BodyProbe.class)
class ControllerExceptionHandlerTest extends RestSliceTest {

    private static final String VIEWS = "/api/odp/views";
    private static final String BODY_PROBE = "/api/probe/body";

    private final Logger handlerLogger = (Logger) LoggerFactory.getLogger(ControllerExceptionHandler.class);
    private final ListAppender<ILoggingEvent> handlerEvents = new ListAppender<>();

    @BeforeEach
    void captureHandlerLog() {
        handlerEvents.start();
        handlerLogger.addAppender(handlerEvents);
    }

    @AfterEach
    void releaseHandlerLog() {
        handlerLogger.detachAppender(handlerEvents);
        handlerEvents.stop();
    }

    @Test
    @DisplayName("L5-04 BolHttpException.badRequest maps to 400 with its message")
    void badRequestMapsTo400() throws Exception {
        expectError(mvc.perform(authorized(post("/api/odp/views/NOPE/reset"))),
                400, "Invalid view name: NOPE", "/api/odp/views/NOPE/reset");

        verify(sampleService, never()).resetDelta();
        verify(secondService, never()).resetDelta();
    }

    @Test
    @DisplayName("L5-04 BolHttpException.notFound maps to 404 with its message")
    void notFoundMapsTo404() throws Exception {
        when(odpConnector.listViews())
                .thenThrow(BolHttpException.notFound("no view in this test"));

        expectError(mvc.perform(authorized(get(VIEWS))), 404, "no view in this test");
    }

    @Test
    @DisplayName("a table lock refusal maps to 409 naming the one table")
    void tableLockedMapsTo409() throws Exception {
        when(odpConnector.listViews()).thenThrow(new TableLockedException(SAMPLE));

        expectError(mvc.perform(authorized(get(VIEWS))), 409,
                "a running load holds the table lock of " + SAMPLE + "; retry when the load has finished");
    }

    @Test
    @DisplayName("exhausted SAP retries map to 503 with their message")
    void exhaustedSapRetriesMapTo503() throws Exception {
        RetryContextSupport ctx = new RetryContextSupport(null);
        ctx.registerThrowable(new RuntimeException("sap down in this test"));
        when(odpConnector.listViews())
                .thenAnswer(inv -> new SapRecoveryCallback().recover(ctx));

        mvc.perform(authorized(get(VIEWS)))
                .andExpect(status().is(503))
                .andExpect(content().contentTypeCompatibleWith(MediaType.APPLICATION_PROBLEM_JSON))
                .andExpect(jsonPath("$.status").value(503))
                .andExpect(jsonPath("$.detail").value(containsString("SAP connection retries exhausted")))
                .andExpect(jsonPath("$.message").value(containsString("SAP connection retries exhausted")));
    }

    @Test
    @DisplayName("an upstream pool failure maps to 503 with its message")
    void upstreamPoolFailureMapsTo503() throws Exception {
        when(odpConnector.listViews())
                .thenThrow(new BolUpstreamUnavailableException("No upstream connection became free within PT1S", null));

        expectError(mvc.perform(authorized(get(VIEWS))), 503, "No upstream connection became free within PT1S");
    }

    @Test
    @DisplayName("an error SAP reported maps to 502 with its message")
    void sapReportedErrorMapsTo502() throws Exception {
        when(odpConnector.listViews())
                .thenThrow(BolRuntimeException.sapError("sap error in this test", "G", "K", null));

        expectError(mvc.perform(authorized(get(VIEWS))), 502, "SAP error group G key K: sap error in this test");
    }

    @Test
    @DisplayName("BolRuntimeConditionException maps to 503 with its message")
    void conditionExceptionMapsTo503() throws Exception {
        when(odpConnector.listViews())
                .thenThrow(BolRuntimeConditionException.withMessage("condition failure in this test"));

        expectError(mvc.perform(authorized(get(VIEWS))), 503, "condition failure in this test");
    }

    @Test
    @DisplayName("a plain BolRuntimeException maps to 500 with a fixed text and none of its message")
    void plainRuntimeExceptionMapsTo500() throws Exception {
        when(odpConnector.listViews())
                .thenThrow(BolRuntimeException.withMessage("runtime failure in this test"));

        expectError(mvc.perform(authorized(get(VIEWS))), 500, "Unexpected error")
                .andExpect(content().string(not(containsString("runtime failure in this test"))));
    }

    @Test
    @DisplayName("a validation failure maps to 400 with its message")
    void validationFailureMapsTo400() throws Exception {
        when(odpConnector.listViews())
                .thenThrow(new BolValidationException("validation failure in this test"));

        expectError(mvc.perform(authorized(get(VIEWS))), 400, "validation failure in this test");
    }

    @Test
    @DisplayName("L5-04 MultipartException maps to 400 with a fixed text")
    void multipartExceptionMapsTo400() throws Exception {
        when(odpConnector.listViews())
                .thenThrow(new MultipartException("multipart failure in this test"));

        expectError(mvc.perform(authorized(get(VIEWS))), 400, "The multipart request could not be read")
                .andExpect(content().string(not(containsString("multipart failure in this test"))));
    }

    @Test
    @DisplayName("L5-04 any other exception maps to 500 with a fixed text and none of its message")
    void otherExceptionMapsTo500WithFixedMessage() throws Exception {
        when(odpConnector.listViews())
                .thenThrow(new IllegalStateException("unexpected failure in this test"));

        expectError(mvc.perform(authorized(get(VIEWS))), 500, "Unexpected error")
                .andExpect(content().string(not(containsString("unexpected failure in this test"))));
    }

    @Test
    @DisplayName("a 400 BolHttpException logs one WARN without stack")
    void badRequestBolHttpExceptionLogsOneWarnWithoutStack() throws Exception {
        mvc.perform(authorized(post("/api/odp/views/NOPE/reset"))).andExpect(status().is(400))
                .andExpect(content().contentTypeCompatibleWith(MediaType.APPLICATION_PROBLEM_JSON));

        assertOneWarnWithoutStack();
    }

    @Test
    @DisplayName("a MultipartException answers 400 and logs one WARN without stack")
    void multipartFailureLogsOneWarnWithoutStack() throws Exception {
        when(odpConnector.listViews())
                .thenThrow(new MultipartException("multipart failure in this test"));

        mvc.perform(authorized(get(VIEWS))).andExpect(status().is(400))
                .andExpect(content().contentTypeCompatibleWith(MediaType.APPLICATION_PROBLEM_JSON));

        assertOneWarnWithoutStack();
    }

    @Test
    @DisplayName("a request body that is not JSON answers 400 with a problem body quoting none of it")
    void unparseableBodyAnswers400() throws Exception {
        mvc.perform(authorized(post(BODY_PROBE)).contentType(MediaType.APPLICATION_JSON)
                        .content("{\"name\": unparseable-in-this-test"))
                .andExpect(status().is(400))
                .andExpect(content().contentTypeCompatibleWith(MediaType.APPLICATION_PROBLEM_JSON))
                .andExpect(jsonPath("$.status").value(400))
                .andExpect(jsonPath("$.instance").value(BODY_PROBE))
                .andExpect(jsonPath("$.message").exists())
                .andExpect(content().string(not(containsString("unparseable-in-this-test"))));

        assertOneWarnWithoutStack();
    }

    @Test
    @DisplayName("a request body failing bean validation answers 400 with a problem body")
    void invalidBodyAnswers400() throws Exception {
        mvc.perform(authorized(post(BODY_PROBE)).contentType(MediaType.APPLICATION_JSON)
                        .content("{\"name\": \"\"}"))
                .andExpect(status().is(400))
                .andExpect(content().contentTypeCompatibleWith(MediaType.APPLICATION_PROBLEM_JSON))
                .andExpect(jsonPath("$.status").value(400))
                .andExpect(jsonPath("$.instance").value(BODY_PROBE));

        assertOneWarnWithoutStack();
    }

    @Test
    @DisplayName("a ConstraintViolationException maps to 400 naming the parameter and quoting no value")
    void constraintViolationMapsTo400() throws Exception {
        Method read = Probe.class.getDeclaredMethod("read", String.class);
        String name = read.getParameters()[0].getName();
        Set<ConstraintViolation<Probe>> violations;
        try (ValidatorFactory factory = Validation.buildDefaultValidatorFactory()) {
            violations = factory.getValidator().forExecutables()
                    .validateParameters(new Probe(), read, new Object[] {"abcXYZ"});
        }
        ConstraintViolationException violation = new ConstraintViolationException(violations);
        when(odpConnector.listViews()).thenThrow(violation);

        expectError(mvc.perform(authorized(get(VIEWS))), 400, "Invalid value for parameter " + name)
                .andExpect(jsonPath("$.parameter").value(name))
                .andExpect(content().string(not(containsString("abcXYZ"))));

        assertOneWarnWithoutStack();
    }

    private void assertOneWarnWithoutStack() {
        assertEquals(1, handlerEvents.list.size(), "ControllerExceptionHandler logger: number of events");
        ILoggingEvent event = handlerEvents.list.get(0);
        assertEquals(Level.WARN, event.getLevel(), "ControllerExceptionHandler logger: level of the event");
        assertNull(event.getThrowableProxy(), "ControllerExceptionHandler logger: throwable of the event");
    }

    private static ResultActions expectError(ResultActions result, int status, String message) throws Exception {
        return expectError(result, status, message, VIEWS);
    }

    private static ResultActions expectError(ResultActions result, int status, String message, String path)
            throws Exception {
        return result.andExpect(status().is(status))
                .andExpect(content().contentTypeCompatibleWith(MediaType.APPLICATION_PROBLEM_JSON))
                .andExpect(jsonPath("$.status").value(status))
                .andExpect(jsonPath("$.title").exists())
                .andExpect(jsonPath("$.detail").value(message))
                .andExpect(jsonPath("$.message").value(message))
                .andExpect(jsonPath("$.instance").value(path));
    }

    /** A method whose one parameter carries a constraint, validated by the test to obtain real violations. */
    private static final class Probe {
        @SuppressWarnings("unused")
        void read(@Size(max = 3) String code) {
            // only its parameter constraint matters
        }
    }

    /**
     * A test-only endpoint that reads a validated JSON body: no product handler reads one, so this is how a real
     * request raises the framework's unreadable-body and bean-validation exceptions.
     */
    @RestController
    static class BodyProbe {
        @PostMapping(path = BODY_PROBE, consumes = MediaType.APPLICATION_JSON_VALUE)
        ResponseEntity<Void> accept(@Valid @RequestBody Payload payload) {
            return ResponseEntity.noContent().build();
        }
    }

    /**
     * The body {@link BodyProbe} reads; a blank name fails bean validation.
     *
     * @param name a non-blank name
     */
    record Payload(@NotBlank String name) {
    }
}
