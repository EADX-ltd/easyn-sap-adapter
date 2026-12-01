package com.eadx.bol.odptokafka.app.controller;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.classic.spi.IThrowableProxy;
import ch.qos.logback.core.AppenderBase;
import com.eadx.bol.odptokafka.adapter.service.base.OdpService;
import com.jayway.jsonpath.JsonPath;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.HttpHeaders;
import org.springframework.test.web.servlet.MvcResult;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.put;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

/**
 * The full-load endpoint {@code PUT /api/odp/views/{tableName}/fullLoad}: the table's service is
 * resolved before the answer, so an unknown table is refused and no load starts; a load runs on the
 * full-load pool and its failure is logged; the answer names the load's id and its status URL, and a
 * second load of a table whose load is queued or running is refused with 409. The status read
 * {@code GET /api/odp/fullLoads/{id}} follows a load to DONE with its record count or FAILED with its
 * message, and answers 404 for an unknown id.
 */
class FullLoadControllerTest extends RestSliceTest {

    @Autowired
    FullLoadExecutor fullLoadExecutor;

    @Test
    @DisplayName("PUT /api/odp/views/NOPE/fullLoad answers 400 with the invalid-view message and starts no load")
    void unknownTable() throws Exception {
        long submittedBefore = fullLoadExecutor.submittedTasks();

        mvc.perform(authorized(put("/api/odp/views/NOPE/fullLoad")))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.message").value("Invalid view name: NOPE"));

        verify(sampleService, never()).loadBatches(any(), any());
        verify(secondService, never()).loadBatches(any(), any());
        assertEquals(submittedBefore, fullLoadExecutor.submittedTasks(), "tasks submitted to the full-load pool");
    }

    @Test
    @DisplayName("a full load that throws logs an ERROR for the table with the exception and its cause")
    void failureLogged() throws Exception {
        doThrow(new IllegalStateException("load failed", new IOException("cause of the failure")))
                .when(sampleService).loadBatches(eq(OdpService.ExtractionMode.F), any());
        Logger executorLogger = (Logger) LoggerFactory.getLogger(FullLoadExecutor.class);
        LatchedAppender appender = new LatchedAppender(SAMPLE);
        appender.start();
        executorLogger.addAppender(appender);
        try {
            MvcResult accepted = mvc.perform(authorized(put("/api/odp/views/" + SAMPLE + "/fullLoad")))
                    .andExpect(status().isAccepted())
                    .andReturn();
            fullLoadExecutor.completion(JsonPath.read(accepted.getResponse().getContentAsString(), "$.id"))
                    .get(5, TimeUnit.SECONDS);

            assertTrue(appender.awaitError(), "ERROR event for table " + SAMPLE);
            ILoggingEvent error = appender.firstError().orElseThrow();
            IThrowableProxy logged = error.getThrowableProxy();
            assertNotNull(logged, "logged exception");
            assertEquals("java.lang.IllegalStateException", logged.getClassName(), "logged exception class");
            assertEquals("load failed", logged.getMessage(), "logged exception message");
            assertNotNull(logged.getCause(), "logged cause");
            assertEquals("java.io.IOException", logged.getCause().getClassName(), "logged cause class");
            assertEquals("cause of the failure", logged.getCause().getMessage(), "logged cause message");
        } finally {
            executorLogger.detachAppender(appender);
            appender.stop();
        }
    }

    @Test
    @DisplayName("a full load runs on a full-load thread, not on the common ForkJoinPool")
    void notOnCommonPool() throws Exception {
        AtomicReference<String> loadThread = new AtomicReference<>();
        CountDownLatch ran = new CountDownLatch(1);
        doAnswer(invocation -> {
            loadThread.set(Thread.currentThread().getName());
            ran.countDown();
            return 0L;
        }).when(sampleService).loadBatches(eq(OdpService.ExtractionMode.F), any());

        MvcResult accepted = mvc.perform(authorized(put("/api/odp/views/" + SAMPLE + "/fullLoad")))
                .andExpect(status().isAccepted())
                .andReturn();

        assertTrue(ran.await(5, TimeUnit.SECONDS), "the full load ran");
        fullLoadExecutor.completion(JsonPath.read(accepted.getResponse().getContentAsString(), "$.id"))
                .get(5, TimeUnit.SECONDS);
        String name = loadThread.get();
        assertNotNull(name, "name of the load thread");
        assertTrue(name.startsWith("full-load-"), "load thread should start with full-load- but was " + name);
        assertFalse(name.contains("ForkJoinPool"), "load thread should not be a ForkJoinPool worker but was " + name);
    }

    @Test
    @DisplayName("a second full load of a table whose load is running is refused with 409 naming the first load's id; another table is accepted")
    void secondLoadOfSameTableRefused() throws Exception {
        CountDownLatch started = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        doAnswer(invocation -> {
            started.countDown();
            if (!release.await(10, TimeUnit.SECONDS)) {
                throw new IllegalStateException("release latch not counted down");
            }
            return 7L;
        }).when(sampleService).loadBatches(eq(OdpService.ExtractionMode.F), any());
        long submittedBefore = fullLoadExecutor.submittedTasks();
        List<String> acceptedIds = new ArrayList<>();
        try {
            MvcResult first = mvc.perform(authorized(put("/api/odp/views/" + SAMPLE + "/fullLoad")))
                    .andExpect(status().isAccepted())
                    .andReturn();
            assertTrue(started.await(5, TimeUnit.SECONDS), "the first load of " + SAMPLE + " started");

            MvcResult second = mvc.perform(authorized(put("/api/odp/views/" + SAMPLE + "/fullLoad")))
                    .andExpect(status().isConflict())
                    .andReturn();
            String firstId = JsonPath.read(first.getResponse().getContentAsString(), "$.id");
            acceptedIds.add(firstId);
            assertEquals("Full load of table " + SAMPLE + " is already queued or running: " + firstId,
                    JsonPath.read(second.getResponse().getContentAsString(), "$.message"), "message of the 409");
            assertEquals("QUEUED", JsonPath.read(first.getResponse().getContentAsString(), "$.state"),
                    "state in the first answer");
            String location = first.getResponse().getHeader(HttpHeaders.LOCATION);
            assertNotNull(location, "Location of the first answer");
            assertTrue(location.endsWith("/api/odp/fullLoads/" + firstId),
                    "Location should end with /api/odp/fullLoads/" + firstId + " but was " + location);

            MvcResult other = mvc.perform(authorized(put("/api/odp/views/" + SECOND + "/fullLoad")))
                    .andExpect(status().isAccepted())
                    .andReturn();
            acceptedIds.add(JsonPath.read(other.getResponse().getContentAsString(), "$.id"));
            assertEquals(submittedBefore + 2, fullLoadExecutor.submittedTasks(), "tasks submitted to the full-load pool");
        } finally {
            release.countDown();
            for (String id : acceptedIds) {
                fullLoadExecutor.completion(id).get(5, TimeUnit.SECONDS);
            }
        }
        verify(sampleService, times(1)).loadBatches(eq(OdpService.ExtractionMode.F), any());
    }

    @Test
    @DisplayName("a full load followed by its id reads RUNNING while it runs and DONE with the fake's record count after")
    void followedToDone() throws Exception {
        CountDownLatch started = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        doAnswer(invocation -> {
            started.countDown();
            if (!release.await(10, TimeUnit.SECONDS)) {
                throw new IllegalStateException("release latch not counted down");
            }
            return 4711L;
        }).when(sampleService).loadBatches(eq(OdpService.ExtractionMode.F), any());
        String id;
        try {
            MvcResult accepted = mvc.perform(authorized(put("/api/odp/views/" + SAMPLE + "/fullLoad")))
                    .andExpect(status().isAccepted())
                    .andReturn();
            id = JsonPath.read(accepted.getResponse().getContentAsString(), "$.id");
            assertTrue(started.await(5, TimeUnit.SECONDS), "the load of " + SAMPLE + " started");

            mvc.perform(authorized(get("/api/odp/fullLoads/" + id)))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.id").value(id))
                    .andExpect(jsonPath("$.table").value(SAMPLE))
                    .andExpect(jsonPath("$.state").value("RUNNING"));
        } finally {
            release.countDown();
        }
        fullLoadExecutor.completion(id).get(5, TimeUnit.SECONDS);

        mvc.perform(authorized(get("/api/odp/fullLoads/" + id)))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.state").value("DONE"))
                .andExpect(jsonPath("$.records").value(4711))
                .andExpect(jsonPath("$.cause").doesNotExist());
    }

    @Test
    @DisplayName("a failing full load followed by its id reads FAILED with the exception's message")
    void followedToFailed() throws Exception {
        doThrow(new IllegalStateException("load failed", new IOException("cause of the failure")))
                .when(secondService).loadBatches(eq(OdpService.ExtractionMode.F), any());

        MvcResult accepted = mvc.perform(authorized(put("/api/odp/views/" + SECOND + "/fullLoad")))
                .andExpect(status().isAccepted())
                .andReturn();
        String id = JsonPath.read(accepted.getResponse().getContentAsString(), "$.id");
        fullLoadExecutor.completion(id).get(5, TimeUnit.SECONDS);

        mvc.perform(authorized(get("/api/odp/fullLoads/" + id)))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.table").value(SECOND))
                .andExpect(jsonPath("$.state").value("FAILED"))
                .andExpect(jsonPath("$.cause").value("load failed"))
                .andExpect(jsonPath("$.records").doesNotExist());
    }

    @Test
    @DisplayName("a full load calls loadBatches with mode F and a non-null load id")
    void fullLoadCarriesLoadId() throws Exception {
        ArgumentCaptor<Long> loadId = ArgumentCaptor.forClass(Long.class);

        MvcResult accepted = mvc.perform(authorized(put("/api/odp/views/" + SAMPLE + "/fullLoad")))
                .andExpect(status().isAccepted())
                .andReturn();
        fullLoadExecutor.completion(JsonPath.read(accepted.getResponse().getContentAsString(), "$.id"))
                .get(5, TimeUnit.SECONDS);

        verify(sampleService, timeout(5000)).loadBatches(eq(OdpService.ExtractionMode.F), loadId.capture());
        assertNotNull(loadId.getValue(), "load id of the full load of " + SAMPLE);
    }

    @Test
    @DisplayName("GET /api/odp/fullLoads/<unknown> answers 404")
    void unknownLoadId() throws Exception {
        String unknown = "00000000-0000-0000-0000-000000000000";

        mvc.perform(authorized(get("/api/odp/fullLoads/" + unknown)))
                .andExpect(status().isNotFound())
                .andExpect(jsonPath("$.message").value("No full load with id " + unknown));
    }

    /**
     * Keeps every event in a thread-safe list and counts down a latch at the first ERROR event whose
     * message names the awaited table, so the test waits on that event instead of polling.
     */
    private static final class LatchedAppender extends AppenderBase<ILoggingEvent> {

        private final String table;
        private final List<ILoggingEvent> events = new CopyOnWriteArrayList<>();
        private final CountDownLatch errorLogged = new CountDownLatch(1);

        LatchedAppender(String table) {
            this.table = table;
        }

        @Override
        protected void append(ILoggingEvent event) {
            events.add(event);
            if (event.getLevel() == Level.ERROR && event.getFormattedMessage().contains(table)) {
                errorLogged.countDown();
            }
        }

        boolean awaitError() throws InterruptedException {
            return errorLogged.await(5, TimeUnit.SECONDS);
        }

        Optional<ILoggingEvent> firstError() {
            return events.stream()
                    .filter(e -> e.getLevel() == Level.ERROR && e.getFormattedMessage().contains(table))
                    .findFirst();
        }
    }
}
