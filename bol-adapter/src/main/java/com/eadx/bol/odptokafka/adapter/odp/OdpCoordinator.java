package com.eadx.bol.odptokafka.adapter.odp;

import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.boot.availability.AvailabilityChangeEvent;
import org.springframework.boot.availability.ReadinessState;
import org.springframework.context.ApplicationEventPublisher;
import org.springframework.stereotype.Component;

import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;

/**
 * Opens the SAP connection at start-up without holding the start-up up; active when {@code odp.services.enabled} is
 * {@code true}.
 */
@Slf4j
@Component
@org.springframework.boot.autoconfigure.condition.ConditionalOnProperty(name = "odp.services.enabled", havingValue = "true")
@RequiredArgsConstructor
public class OdpCoordinator {

    private final OdpDataProvider odpDataProvider;
    private final ApplicationEventPublisher eventPublisher;

    // the start-up connection, kept so that the shutdown can cancel it
    private volatile CompletableFuture<Void> startUp;

    /**
     * Starts {@link OdpDataProvider#initConnection()} on the common fork-join pool and returns at once. When the
     * connection fails to open, logs the cause as an error and publishes readiness {@code REFUSING_TRAFFIC}; the
     * application keeps running. The start-up is kept so that {@link #shutdown()} can cancel it; a cancelled start-up
     * logs INFO and neither logs an error nor changes readiness.
     */
    @PostConstruct
    public void init() {
        CompletableFuture<Void> started = CompletableFuture.runAsync(odpDataProvider::initConnection);
        startUp = started;
        started.whenComplete((ignored, failure) -> {
            if (failure == null) {
                return;
            }
            Throwable cause = failure instanceof CompletionException && failure.getCause() != null ? failure.getCause() : failure;
            if (cause instanceof CancellationException) {
                log.info("SAP connection start-up cancelled at shutdown");
            } else {
                startUpFailed(failure);
            }
        });
    }

    /**
     * Cancels a start-up connection still in progress; the provider's own shutdown guard is what keeps a running JCo
     * call from registering.
     */
    @PreDestroy
    public void shutdown() {
        CompletableFuture<Void> started = startUp;
        if (started != null) {
            started.cancel(false);
        }
    }

    void startUpFailed(Throwable failure) {
        Throwable cause = failure instanceof CompletionException && failure.getCause() != null ? failure.getCause() : failure;
        log.error("SAP connection failed to open at start-up; readiness set to REFUSING_TRAFFIC: {}", cause.getMessage(), cause);
        AvailabilityChangeEvent.publish(eventPublisher, this, ReadinessState.REFUSING_TRAFFIC);
    }

}
