package com.eadx.bol.odptokafka.app.config;

import com.eadx.bol.odptokafka.adapter.odp.impl.OdpProperties;
import com.eadx.bol.odptokafka.adapter.tasks.SchedulersProperties;
import com.eadx.bol.odptokafka.adapter.tasks.slot.S4Properties;
import jakarta.annotation.PostConstruct;
import lombok.extern.slf4j.Slf4j;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.env.Environment;

/**
 * Logs the four role flags of the context at start.
 */
@Configuration
@Slf4j
@EnableConfigurationProperties({S4Properties.class, SchedulersProperties.class, OdpProperties.class})
class EnvConfig {

    private final String s4SchedulerEnabled;
    private final String schedulersEnabled;
    private final String odpServicesEnabled;
    private final String monitoringEnabled;

    /**
     * Creates the configuration from the bound settings that carry the role flags; the monitoring flag has no bound
     * settings class here, so it is read from the environment as configured.
     *
     * @param s4Properties         the S/4 settings, holding {@code s4.scheduler.enabled}
     * @param schedulersProperties the schedulers settings, holding {@code schedulers.enabled}
     * @param odpProperties        the ODP settings, holding {@code odp.services.enabled}
     * @param environment          the environment, holding {@code monitoring.enabled} (absent when not configured)
     */
    public EnvConfig(S4Properties s4Properties, SchedulersProperties schedulersProperties, OdpProperties odpProperties,
                     Environment environment) {
        this.s4SchedulerEnabled = s4Properties.scheduler().enabled();
        this.schedulersEnabled = String.valueOf(schedulersProperties.enabled());
        this.odpServicesEnabled = odpProperties.services().enabled();
        this.monitoringEnabled = environment.getProperty("monitoring.enabled");
    }

    /**
     * Logs the four role flags.
     */
    @PostConstruct
    public void init() {
        // Log injected properties
        log.info("==== Injected Properties ====");
        log.info("s4.scheduler.enabled: {}", s4SchedulerEnabled);
        log.info("schedulers.enabled: {}", schedulersEnabled);
        log.info("odp.services.enabled: {}", odpServicesEnabled);
        log.info("monitoring.enabled: {}", monitoringEnabled);
    }
}
