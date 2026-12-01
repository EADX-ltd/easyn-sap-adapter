package com.eadx.bol.odptokafka.adapter.odp.impl;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import com.eadx.bol.odptokafka.common.exception.BolRuntimeException;
import com.sap.conn.jco.JCoException;
import com.sap.conn.jco.JCoTable;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.slf4j.LoggerFactory;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * The log events {@link OdpUtils} writes on the load path: turning a JCo error into the product's exception writes none,
 * because the handler the exception is thrown to logs it once. The events are read from a logback appender on the logger
 * of {@link OdpUtils}; the JCo error is a real {@link JCoException}, which needs no native library. A message table SAP
 * returns is logged at the level its TYPE letter means: an abort row is an error. The table is a mock of {@link JCoTable},
 * the JCo boundary.
 */
class OdpUtilsLogTest {

    private final Logger logger = (Logger) LoggerFactory.getLogger(OdpUtils.class);

    private final ListAppender<ILoggingEvent> appender = new ListAppender<>();

    @BeforeEach
    void attachAppender() {
        appender.start();
        logger.addAppender(appender);
    }

    @AfterEach
    void detachAppender() {
        logger.detachAppender(appender);
        appender.stop();
    }

    @Test
    @DisplayName("sapError of a JCoException writes no log event")
    void sapErrorWritesNoLogEvent() {
        JCoException jcoException = new JCoException(JCoException.JCO_ERROR_COMMUNICATION, "KEY", "test message");

        BolRuntimeException error = OdpUtils.sapError(jcoException);

        assertSame(jcoException, error.getCause(), "cause of the exception OdpUtils.sapError returns");
        assertEquals(0, appender.list.size(), "log events of OdpUtils.sapError");
    }

    @Test
    @DisplayName("logErrors writes one ERROR event for one abort row")
    void logErrorsWritesOneErrorEventForOneAbortRow() {
        JCoTable table = mock(JCoTable.class);
        when(table.getNumRows()).thenReturn(1);
        when(table.getString("TYPE")).thenReturn("A");
        when(table.getString("MESSAGE")).thenReturn("abort text");
        when(table.getString("ID")).thenReturn("CL");
        when(table.getString("NUMBER")).thenReturn("001");

        OdpUtils.logErrors(table);

        long errors = appender.list.stream().filter(event -> event.getLevel() == Level.ERROR).count();
        assertEquals(1, errors, "ERROR events of OdpUtils.logErrors for one ET_RETURN row of type A");
    }
}
