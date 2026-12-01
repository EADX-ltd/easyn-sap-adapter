package com.eadx.bol.odptokafka.adapter.odp;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import com.eadx.bol.odptokafka.common.exception.BolRuntimeException;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.slf4j.LoggerFactory;
import org.springframework.boot.availability.AvailabilityChangeEvent;
import org.springframework.boot.availability.AvailabilityState;
import org.springframework.boot.availability.ReadinessState;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.ApplicationEvent;

import java.util.List;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.verify;

/**
 * Tests that a failed SAP connection at start-up of {@code OdpCoordinator} is logged with its cause and turns readiness
 * to refusing traffic, while a successful start leaves both alone, and that shutting down cancels a start-up still in
 * progress. An {@code ApplicationContextRunner} with a mocked {@code OdpDataProvider}, events and log lines recorded by
 * the test.
 */
class OdpCoordinatorStartupTest {

    private final OdpDataProvider provider = mock(OdpDataProvider.class);

    private final BlockingQueue<AvailabilityState> states = new LinkedBlockingQueue<>();

    // The listener is added before refresh, so it is registered before any singleton exists and cannot miss
    // an event that the coordinator's start-up thread publishes while the context is still being built.
    private final ApplicationContextRunner runner = new ApplicationContextRunner()
            .withPropertyValues("odp.services.enabled=true")
            .withBean(OdpDataProvider.class, () -> provider)
            .withUserConfiguration(OdpCoordinator.class)
            .withInitializer(context -> context.addApplicationListener(this::record));

    private final Logger coordinatorLogger = (Logger) LoggerFactory.getLogger(OdpCoordinator.class);
    private final ListAppender<ILoggingEvent> appender = new ListAppender<>();

    @BeforeEach
    void attachAppender() {
        appender.start();
        coordinatorLogger.addAppender(appender);
    }

    @AfterEach
    void detachAppender() {
        coordinatorLogger.detachAppender(appender);
        appender.stop();
    }

    @Test
    @DisplayName("a start-up connection failure is logged with its cause and refuses traffic")
    void startUpFailureIsLoggedAndRefusesTraffic() {
        doThrow(BolRuntimeException.withMessage("logon refused by the test")).when(provider).initConnection();

        runner.run(context -> {
            AvailabilityState state = states.poll(5, TimeUnit.SECONDS);
            assertEquals(ReadinessState.REFUSING_TRAFFIC, state);

            List<ILoggingEvent> errors = errorEvents();
            assertEquals(1, errors.size());
            String message = errors.get(0).getFormattedMessage();
            assertTrue(message.contains("SAP connection failed to open at start-up"), message);
            assertTrue(message.contains("logon refused by the test"), message);
        });
    }

    @Test
    @DisplayName("a successful start-up leaves readiness and the error log alone")
    void successfulStartUpLeavesReadinessAlone() {
        runner.run(context -> {
            verify(provider, timeout(2000)).initConnection();
            assertNull(states.poll(300, TimeUnit.MILLISECONDS));
            assertTrue(errorEvents().isEmpty());
        });
    }

    @Test
    @DisplayName("shutting down cancels a start-up connection still in progress; its late failure is neither logged as an error nor refuses traffic")
    void shutdownCancelsTheStartUpInProgress() throws InterruptedException {
        CountDownLatch release = new CountDownLatch(1);
        CountDownLatch returned = new CountDownLatch(1);
        doAnswer(invocation -> {
            try {
                release.await(5, TimeUnit.SECONDS);
                throw BolRuntimeException.withMessage("late logon failure from the test");
            } finally {
                returned.countDown();
            }
        }).when(provider).initConnection();

        try {
            runner.run(context -> verify(provider, timeout(2000)).initConnection());

            List<ILoggingEvent> cancellations = infoEvents().stream()
                    .filter(event -> event.getFormattedMessage().contains("SAP connection start-up cancelled at shutdown"))
                    .toList();
            assertEquals(1, cancellations.size(), "no cancellation logged at shutdown");

            release.countDown();
            assertTrue(returned.await(5, TimeUnit.SECONDS));
            assertNull(states.poll(300, TimeUnit.MILLISECONDS), "readiness changed after shutdown");
            assertTrue(errorEvents().isEmpty(), "start-up error logged after shutdown");
        } finally {
            release.countDown();
        }
    }

    private List<ILoggingEvent> errorEvents() {
        return appender.list.stream().filter(event -> event.getLevel() == Level.ERROR).toList();
    }

    private List<ILoggingEvent> infoEvents() {
        return appender.list.stream().filter(event -> event.getLevel() == Level.INFO).toList();
    }

    // Spring cannot resolve the event type of a method reference, so the listener receives every event.
    private void record(ApplicationEvent event) {
        if (event instanceof AvailabilityChangeEvent<?> change) {
            states.add(change.getState());
        }
    }
}
