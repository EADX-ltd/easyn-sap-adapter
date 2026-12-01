package com.eadx.bol.odptokafka.app.odp;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import com.eadx.bol.odptokafka.adapter.odp.OdpDataProvider;
import com.eadx.bol.odptokafka.adapter.odp.impl.JcoLogonConfiguration;
import com.eadx.bol.odptokafka.adapter.odp.impl.OdpDataProviderImpl;
import com.eadx.bol.odptokafka.app.replay.NativeJcoLibrary;
import com.eadx.bol.odptokafka.app.SapPlaceholders;
import com.sap.conn.jco.ext.Environment;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.slf4j.LoggerFactory;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The SAP destination provider lives as long as the Spring context that registered it: the real
 * {@link OdpDataProviderImpl} registers itself with JCo when it opens the connection, and closing the context removes
 * the registration, so a later context in the same JVM starts without it. The logon fails inside SAP's JCo library
 * itself: no application server host is configured, so JCo rejects the destination locally and no SAP system is
 * called. No retry configuration is loaded, so the logon runs once. A connection that opens after the context shut
 * down registers nothing. The tag makes {@code bol-app}'s surefire run it in the execution
 * {@code jco-provider-own-jvm} only, a JVM of its own.
 */
@Tag("jco-provider-own-jvm")
@ExtendWith(NativeJcoLibrary.class)
class DestinationProviderLifecycleTest {

    private final ApplicationContextRunner runner = new ApplicationContextRunner()
            .withUserConfiguration(JcoLogonConfiguration.class, OdpDataProviderImpl.class)
            .withPropertyValues(
                    "odp.services.enabled=true",
                    "jco.client.client=000",
                    "jco.client.user=TESTUSER",
                    "jco.client.passwd=test-secret",
                    "jco.client.lang=EN",
                    "jco.client.sysnr=00",
                    "jco.client.r3name=TST",
                    SapPlaceholders.NO_HOST,
                    "odp.connection.wait.ms=100");

    @Test
    @DisplayName("closing the context unregisters the SAP destination provider it registered")
    void closingTheContextUnregistersTheDestinationProvider() {
        assertFalse(Environment.isDestinationDataProviderRegistered(),
                "destination provider registered before the context started");

        runner.run(context -> {
            assertThrows(RuntimeException.class, context.getBean(OdpDataProvider.class)::initConnection,
                    "logon without an application server host fails");
            assertTrue(Environment.isDestinationDataProviderRegistered(),
                    "destination provider registered while the context runs");
        });

        assertFalse(Environment.isDestinationDataProviderRegistered(),
                "destination provider registered after the context closed");
    }

    @Test
    @DisplayName("a start-up connection that ends after shutdown leaves no SAP destination provider registered")
    void connectionAfterShutdownRegistersNoProvider() {
        assertFalse(Environment.isDestinationDataProviderRegistered(),
                "destination provider registered before the context started");

        runner.run(context -> {
            OdpDataProviderImpl provider = context.getBean(OdpDataProviderImpl.class);
            Logger providerLogger = (Logger) LoggerFactory.getLogger(OdpDataProviderImpl.class);
            ListAppender<ILoggingEvent> appender = new ListAppender<>();
            appender.start();
            providerLogger.addAppender(appender);
            try {
                provider.unregisterDestinationProvider();
                try {
                    provider.initConnection();
                } catch (RuntimeException ignored) {
                    // a provider that registers goes on to a logon that fails without a host
                }
                assertFalse(Environment.isDestinationDataProviderRegistered(),
                        "destination provider registered by a start-up connection that ended after shutdown");
                long shutDownNotices = appender.list.stream()
                        .filter(event -> event.getLevel() == Level.INFO)
                        .filter(event -> event.getFormattedMessage().contains("the provider has shut down"))
                        .count();
                assertEquals(1, shutDownNotices, "INFO lines saying the provider has shut down");
            } finally {
                providerLogger.detachAppender(appender);
            }
        });

        assertFalse(Environment.isDestinationDataProviderRegistered(),
                "destination provider registered after the context closed");
    }
}
