package com.eadx.bol.odptokafka.adapter.odp.impl;

import com.eadx.bol.odptokafka.common.exception.BolRuntimeException;
import com.eadx.bol.odptokafka.common.retry.annotation.BolRetry;
import com.eadx.bol.odptokafka.common.retry.annotation.BolRetryCondition;
import com.eadx.bol.odptokafka.common.retry.pregenerated.LoggingRetryListener;
import com.eadx.bol.odptokafka.adapter.odp.OdpDataProvider;
import com.eadx.bol.odptokafka.adapter.retry.SapRetryPolicy;
import com.eadx.bol.odptokafka.adapter.retry.SapBackoffPolicy;
import com.eadx.bol.odptokafka.adapter.retry.SapRecoveryCallback;
import com.sap.conn.jco.JCoDestination;
import com.sap.conn.jco.JCoDestinationManager;
import com.sap.conn.jco.JCoException;
import com.sap.conn.jco.JCoRepository;
import com.sap.conn.jco.ext.DestinationDataEventListener;
import com.sap.conn.jco.ext.Environment;
import jakarta.annotation.PreDestroy;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.env.PropertyResolver;
import org.springframework.util.StringUtils;

import java.util.List;
import java.util.Properties;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static com.eadx.bol.odptokafka.common.retry.RetryConditions.ODP_CONNECTION;

/**
 * {@link OdpDataProvider} built from the {@code jco.client.*} logon settings, the host logon and the {@code odp.*}
 * settings; active when {@code odp.services.enabled} is {@code true}. It answers the same logon properties for every
 * destination name JCo asks for, never reports a change of them, and opens the destination
 * {@code ABAP_AS_WITHOUT_POOL}. {@link #initConnection()} is retried under the SAP retry policy and back-off; the
 * getters wait up to {@code odp.connection.wait.ms} milliseconds for it. Repository lookups are sent without JCo's
 * round-trip optimisation.
 */
@Configuration
@org.springframework.boot.autoconfigure.condition.ConditionalOnProperty(name = "odp.services.enabled", havingValue = "true")
@EnableConfigurationProperties({JcoClientProperties.class, OdpProperties.class})
@Slf4j
public class OdpDataProviderImpl implements OdpDataProvider {

    /** SNC and pool settings sent only when configured: SNC protects the RFC traffic, the pool sizes the parallel connections. */
    private static final List<String> OPTIONAL_SETTINGS = List.of(
            JCO_SNC_MODE,
            JCO_SNC_SSO,
            JCO_SNC_PARTNERNAME,
            JCO_SNC_QOP,
            JCO_SNC_MYNAME,
            JCO_SNC_LIBRARY,
            JCO_POOL_CAPACITY,
            JCO_PEAK_LIMIT);

    private final Properties jcoProperties = new Properties();
    // guarded by connectionOpen: written once before countDown() in connectionOpened, read only after await
    private JCoDestination destination;
    private JCoRepository jCoRepository;
    private final CountDownLatch connectionOpen = new CountDownLatch(1);
    private final long connectionWaitMs;
    private final Object registrationLock = new Object();
    // guarded by registrationLock: set once this instance registered itself with JCo; only then does it unregister at
    // context close
    private boolean registeredHere;
    // guarded by registrationLock: set by the shutdown; a later initConnection registers nothing
    private boolean closed;

    /**
     * Builds the destination from the logon settings and copies each optional SNC and pool setting
     * that has text in {@code optionalSettings}; an unset or blank one is not sent.
     *
     * @param client           the logon settings ({@code jco.client.*}); the host comes from {@code logon}
     * @param logon            host-specific logon (application server or message server)
     * @param odp              the ODP settings; {@code odp.connection.wait.ms} is how long a caller waits for the
     *                         connection to open
     * @param optionalSettings where the optional settings are read, keyed by their JCo property names
     */
    @Autowired
    public OdpDataProviderImpl(JcoClientProperties client,
                               JcoLogon logon,
                               OdpProperties odp,
                               PropertyResolver optionalSettings) {
        jcoProperties.setProperty(JCO_CLIENT, client.client());
        jcoProperties.setProperty(JCO_USER, client.user());
        jcoProperties.setProperty(JCO_PASSWD, client.passwd());
        jcoProperties.setProperty(JCO_LANG, client.lang());
        jcoProperties.setProperty(JCO_SYSNR, client.sysnr());
        // a blank system name is left out rather than sent empty
        if (StringUtils.hasText(client.r3name())) {
            jcoProperties.setProperty(JCO_R3NAME, client.r3name());
        }
        logon.addTo(jcoProperties);
        for (String key : OPTIONAL_SETTINGS) {
            String value = optionalSettings.getProperty(key);
            if (StringUtils.hasText(value)) {
                jcoProperties.setProperty(key, value);
            }
        }
        // classic repository lookups; JCo 3.1 otherwise looks up metadata through a function module the SAP account may not be allowed to call
        jcoProperties.setProperty(JCO_REPOSITORY_ROUNDTRIP_OPTIMIZATION, "0");
        this.connectionWaitMs = odp.connection().openWait().ms();
    }

    @Override
    @BolRetry(retryPolicy = SapRetryPolicy.class, backOffPolicy = SapBackoffPolicy.class, retryListeners = {LoggingRetryListener.class},
            condition = ODP_CONNECTION, recoveryCallback = SapRecoveryCallback.class)
    public void initConnection() {
        synchronized (registrationLock) {
            if (closed) {
                log.info("SAP destination provider not registered: the provider has shut down");
                return;
            }
            if (!Environment.isDestinationDataProviderRegistered()) {
                Environment.registerDestinationDataProvider(this);
                registeredHere = true;
            }
        }
        try {
            JCoDestination opened = JCoDestinationManager.getDestination("ABAP_AS_WITHOUT_POOL");
            connectionOpened(opened, opened.getRepository());
        } catch (JCoException jCoException) {
            throw BolRuntimeException.wrap(jCoException);
        }
    }

    /**
     * Removes this provider from JCo when the context closes, so a later context in the same JVM starts without it.
     * Does nothing when this instance did not register itself: a provider registered by another component stays.
     * Marks the provider closed, so an {@code initConnection} still running in the background registers nothing
     * afterwards.
     */
    @PreDestroy
    public void unregisterDestinationProvider() {
        synchronized (registrationLock) {
            closed = true;
            if (!registeredHere || !Environment.isDestinationDataProviderRegistered()) {
                return;
            }
            try {
                Environment.unregisterDestinationDataProvider(this);
                registeredHere = false;
            } catch (IllegalStateException e) {
                log.warn("SAP destination provider could not be unregistered: {}", e.getMessage());
            }
        }
    }

    /** Publishes the open connection and releases every caller waiting for it. */
    void connectionOpened(JCoDestination openedDestination, JCoRepository openedRepository) {
        destination = openedDestination;
        jCoRepository = openedRepository;
        connectionOpen.countDown();
    }

    /** The connection opens in the background: a caller waits for it up to the configured limit. */
    private void awaitConnection() {
        try {
            if (connectionOpen.await(connectionWaitMs, TimeUnit.MILLISECONDS)) {
                return;
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new BolRuntimeException("Interrupted while waiting for the SAP connection to open", e);
        }
        throw BolRuntimeException.withMessage("SAP connection is not open yet after " + connectionWaitMs + " ms");
    }

    @Override
    public Properties getDestinationProperties(String destination) {
        return jcoProperties;
    }

    @Override
    public boolean supportsEvents() {
        return false;
    }

    @Override
    public void setDestinationDataEventListener(DestinationDataEventListener destinationDataEventListener) {

    }

    @Override
    @BolRetryCondition(condition = ODP_CONNECTION)
    public JCoDestination getDestination() {
        awaitConnection();
        return destination;
    }

    @Override
    @BolRetryCondition(condition = ODP_CONNECTION)
    public JCoRepository getJCoRepository() {
        awaitConnection();
        return jCoRepository;
    }

}
