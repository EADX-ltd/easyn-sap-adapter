package com.eadx.bol.odptokafka.app.controller;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import com.eadx.bol.odptokafka.adapter.service.base.TableLockedException;
import com.jayway.jsonpath.JsonPath;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.test.web.servlet.MvcResult;

import java.util.List;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.doThrow;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

/**
 * A reset of all tables over a locked table is logged at WARN without a stack trace; the maintenance reset
 * endpoint is otherwise driven over the replayed RESET in {@code MaintenanceResetReplayTest}.
 */
class MaintenanceAndMonitoringEndpointTest extends RestSliceTest {

    @Autowired
    private OperationExecutor operationExecutor;

    @Test
    @DisplayName("POST /api/odp/tables/resets over a locked table logs one WARN naming the table without a stack "
            + "trace and no ERROR")
    void resetAllOverALockedTableLogsOneWarnWithoutStackTrace() throws Exception {
        TableLockedException locked = new TableLockedException(SAMPLE);
        doThrow(locked).when(sampleService).resetDelta();
        Logger controllerLogger = (Logger) LoggerFactory.getLogger(MaintenanceController.class);
        ListAppender<ILoggingEvent> appender = new ListAppender<>();
        appender.start();
        controllerLogger.addAppender(appender);
        try {
            MvcResult accepted = mvc.perform(authorized(post("/api/odp/tables/resets")))
                    .andExpect(status().isAccepted())
                    .andReturn();
            operationExecutor.completion(JsonPath.read(accepted.getResponse().getContentAsString(), "$.id"))
                    .get(5, TimeUnit.SECONDS);
        } finally {
            controllerLogger.detachAppender(appender);
            appender.stop();
        }

        List<ILoggingEvent> warnings = appender.list.stream()
                .filter(event -> event.getLevel() == Level.WARN)
                .toList();
        assertEquals(1, warnings.size(), "WARN events of MaintenanceController");
        ILoggingEvent warning = warnings.get(0);
        assertTrue(warning.getFormattedMessage().contains(SAMPLE), "table in the WARN of MaintenanceController");
        assertTrue(warning.getFormattedMessage().contains(locked.getMessage()),
                "exception message in the WARN of MaintenanceController");
        assertNull(warning.getThrowableProxy(), "throwable of the WARN of MaintenanceController");
        assertEquals(0, appender.list.stream().filter(event -> event.getLevel() == Level.ERROR).count(),
                "ERROR events of MaintenanceController");
    }
}
