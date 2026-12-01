package com.eadx.bol.odptokafka.adapter.odp.impl;

import com.eadx.bol.odptokafka.adapter.odp.OdpDataProvider;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.ConfigDataApplicationContextInitializer;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;

import java.util.List;
import java.util.Properties;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Which optional JCo settings (SNC and connection pool) the provider copies into the destination
 * properties. The provider is created by Spring from configuration properties; only
 * {@code getDestinationProperties} is called, so no connection is opened and nothing is
 * registered with JCo. Every host is a reserved {@code .invalid} name that can never resolve.
 */
class JcoOptionalSettingsTest {

    private static final String DESTINATION = "ABAP_AS_WITHOUT_POOL";

    private final ApplicationContextRunner runner = SapTestSettings.runner(SapTestSettings.ProviderScan.class);

    @Test
    @DisplayName("every SNC setting (mode, sso, partnername, qop, myname, lib) reaches the destination properties")
    void sncSettings_shouldReachDestinationProperties() {
        runner.withPropertyValues(SapTestSettings.common())
                .withPropertyValues("jco.client.snc_mode=1", "jco.client.snc_sso=0",
                        "jco.client.snc_partnername=p:CN=X", "jco.client.snc_qop=8",
                        "jco.client.snc_myname=p:CN=Y", "jco.client.snc_lib=/opt/snc/libsnc.so")
                .run(context -> {
                    assertThat(context).hasSingleBean(OdpDataProvider.class);
                    Properties props = context.getBean(OdpDataProvider.class).getDestinationProperties(DESTINATION);
                    assertAll(
                            () -> assertEquals("1", props.getProperty("jco.client.snc_mode"), "jco.client.snc_mode"),
                            () -> assertEquals("0", props.getProperty("jco.client.snc_sso"), "jco.client.snc_sso"),
                            () -> assertEquals("p:CN=X", props.getProperty("jco.client.snc_partnername"),
                                    "jco.client.snc_partnername"),
                            () -> assertEquals("8", props.getProperty("jco.client.snc_qop"), "jco.client.snc_qop"),
                            () -> assertEquals("p:CN=Y", props.getProperty("jco.client.snc_myname"),
                                    "jco.client.snc_myname"),
                            () -> assertEquals("/opt/snc/libsnc.so", props.getProperty("jco.client.snc_lib"),
                                    "jco.client.snc_lib"));
                });
    }

    @Test
    @DisplayName("without SNC settings no jco.client.snc_ key is sent")
    void withoutSncSettings_shouldSendNoSncKey() {
        runner.withPropertyValues(SapTestSettings.common())
                .run(context -> {
                    assertThat(context).hasSingleBean(OdpDataProvider.class);
                    Properties props = context.getBean(OdpDataProvider.class).getDestinationProperties(DESTINATION);
                    List<String> sncKeys = props.stringPropertyNames().stream()
                            .filter(key -> key.startsWith("jco.client.snc_"))
                            .toList();
                    assertTrue(sncKeys.isEmpty(), "jco.client.snc_");
                });
    }

    @Test
    @DisplayName("pool capacity and peak limit reach the destination properties")
    void poolSettings_shouldReachDestinationProperties() {
        runner.withPropertyValues(SapTestSettings.common())
                .withPropertyValues("jco.destination.pool_capacity=7", "jco.destination.peak_limit=9")
                .run(context -> {
                    assertThat(context).hasSingleBean(OdpDataProvider.class);
                    Properties props = context.getBean(OdpDataProvider.class).getDestinationProperties(DESTINATION);
                    assertAll(
                            () -> assertEquals("7", props.getProperty("jco.destination.pool_capacity"),
                                    "jco.destination.pool_capacity"),
                            () -> assertEquals("9", props.getProperty("jco.destination.peak_limit"),
                                    "jco.destination.peak_limit"));
                });
    }

    @Test
    @DisplayName("common.properties states pool capacity 12 and peak limit 24")
    void commonProperties_shouldStatePoolDefaults() {
        runner.withInitializer(new ConfigDataApplicationContextInitializer())
                .withPropertyValues(
                        "odp.services.enabled=true",
                        "JCO_CLIENT_ASHOST=ashost.invalid",
                        "JCO_CLIENT_USER=TESTUSER",
                        "JCO_CLIENT_PASSWD=test-secret")
                .run(context -> {
                    assertThat(context).hasSingleBean(OdpDataProvider.class);
                    Properties props = context.getBean(OdpDataProvider.class).getDestinationProperties(DESTINATION);
                    assertAll(
                            () -> assertEquals("12", props.getProperty("jco.destination.pool_capacity"),
                                    "jco.destination.pool_capacity"),
                            () -> assertEquals("24", props.getProperty("jco.destination.peak_limit"),
                                    "jco.destination.peak_limit"));
                });
    }
}
