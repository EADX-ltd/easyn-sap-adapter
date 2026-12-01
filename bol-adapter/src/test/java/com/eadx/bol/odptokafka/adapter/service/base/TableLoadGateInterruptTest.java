package com.eadx.bol.odptokafka.adapter.service.base;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import com.eadx.bol.odptokafka.adapter.service.base.OdpService.ExtractionMode;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * A load waiting in {@link TableLoadGate#load} for a busy table lock and interrupted there is told apart from a load
 * refused because the lock stayed busy: no busy-lock WARN, its own exception, and the thread's interrupt flag kept.
 */
class TableLoadGateInterruptTest {

    private static final String TABLE = "TABLE_A";

    private final Logger gateLogger = (Logger) LoggerFactory.getLogger(TableLoadGate.class);
    private final ListAppender<ILoggingEvent> appender = new ListAppender<>();

    @BeforeEach
    void attachAppender() {
        appender.start();
        gateLogger.addAppender(appender);
    }

    @AfterEach
    void detachAppender() {
        gateLogger.detachAppender(appender);
        appender.stop();
    }

    @Test
    @DisplayName("an interrupted wait for the table lock keeps the interrupt flag and logs no busy-lock WARN")
    void interruptedWaitKeepsFlagAndLogsNoBusyLockWarn() throws InterruptedException {
        TableLoadGate<String, Object, Object> gate = new TableLoadGate<>();
        AtomicReference<RuntimeException> thrown = new AtomicReference<>();
        AtomicBoolean interruptFlag = new AtomicBoolean();
        Thread waiter = new Thread(() -> {
            try {
                gate.load(ExtractionMode.F, 1L, TABLE, mode -> 0L, Duration.ofMinutes(1));
            } catch (RuntimeException e) {
                thrown.set(e);
            }
            interruptFlag.set(Thread.currentThread().isInterrupted());
        }, "table-lock-waiter");

        gate.lock().lock();
        try {
            waiter.start();
            long deadline = System.nanoTime() + Duration.ofSeconds(5).toNanos();
            while (!gate.lock().hasQueuedThread(waiter) && System.nanoTime() < deadline) {
                Thread.sleep(10);
            }
            assertTrue(gate.lock().hasQueuedThread(waiter), "waiter queued on the table lock within 5 s");
            waiter.interrupt();
            waiter.join(Duration.ofSeconds(5).toMillis());
            assertFalse(waiter.isAlive(), "table-lock-waiter released by its interrupt within 5 s");
        } finally {
            gate.lock().unlock();
        }

        assertEquals(0, appender.list.stream()
                        .filter(event -> event.getLevel() == Level.WARN)
                        .filter(event -> event.getFormattedMessage().contains("not free after"))
                        .count(),
                "WARN events containing 'not free after'");
        assertTrue(interruptFlag.get(), "interrupt flag of the waiting thread after the load returned");
        assertInstanceOf(TableLockInterruptedException.class, thrown.get(), "exception thrown by the interrupted load");
        assertEquals(1, appender.list.stream()
                        .filter(event -> event.getFormattedMessage()
                                .contains("interrupted while waiting for the table lock"))
                        .count(),
                "events containing 'interrupted while waiting for the table lock'");
    }
}
