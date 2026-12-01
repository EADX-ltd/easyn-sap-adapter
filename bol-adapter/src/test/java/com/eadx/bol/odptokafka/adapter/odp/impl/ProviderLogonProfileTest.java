package com.eadx.bol.odptokafka.adapter.odp.impl;

import com.eadx.bol.odptokafka.adapter.odp.OdpDataProvider;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.ConfigDataApplicationContextInitializer;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;

import java.util.Properties;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

/**
 * Which JCo logon the provider wiring builds for each profile. The providers are created by
 * Spring from configuration properties; only {@code getDestinationProperties} is called, so no
 * connection is opened and nothing is registered with JCo. Every host is a reserved
 * {@code .invalid} name that can never resolve.
 */
class ProviderLogonProfileTest {

    private static final String DESTINATION = "ABAP_AS_WITHOUT_POOL";

    private final ApplicationContextRunner runner = SapTestSettings.runner(SapTestSettings.ProviderScan.class);

    @Test
    @DisplayName("L1-18 profile ms takes the message-server host from jco.client.mshost")
    void msProfile_shouldTakeMessageServerHostFromMshost() {
        runner.withPropertyValues(SapTestSettings.common())
                .withPropertyValues("spring.profiles.active=ms")
                .run(context -> {
                    assertThat(context).hasSingleBean(OdpDataProvider.class);
                    Properties props = context.getBean(OdpDataProvider.class).getDestinationProperties(DESTINATION);
                    assertAll(
                            () -> assertEquals("mshost.invalid", props.getProperty("jco.client.mshost"), "jco.client.mshost"),
                            () -> assertEquals("sapmsTST", props.getProperty("jco.client.msserv"), "jco.client.msserv"),
                            () -> assertEquals("PUBLIC", props.getProperty("jco.client.group"), "jco.client.group"),
                            () -> assertNull(props.getProperty("jco.client.ashost"), "jco.client.ashost"));
                });
    }

    @Test
    @DisplayName("L1-18 without profile ms the host comes from jco.client.ashost")
    void defaultProfile_shouldTakeHostFromAshost() {
        runner.withPropertyValues(SapTestSettings.common())
                .run(context -> {
                    assertThat(context).hasSingleBean(OdpDataProvider.class);
                    Properties props = context.getBean(OdpDataProvider.class).getDestinationProperties(DESTINATION);
                    assertAll(
                            () -> assertEquals("ashost.invalid", props.getProperty("jco.client.ashost"), "jco.client.ashost"),
                            () -> assertNull(props.getProperty("jco.client.mshost"), "jco.client.mshost"));
                });
    }

    @Test
    @DisplayName("L1-18 profile ms reads JCO_CLIENT_MSHOST through application-ms.properties")
    void msProfile_shouldReadMshostFromEnvironmentVariable() {
        runner.withInitializer(new ConfigDataApplicationContextInitializer())
                .withPropertyValues(
                        "spring.profiles.active=ms",
                        "odp.services.enabled=true",
                        "JCO_CLIENT_USER=TESTUSER",
                        "JCO_CLIENT_PASSWD=test-secret",
                        "JCO_CLIENT_ASHOST=ashost.invalid",
                        "JCO_CLIENT_MSHOST=mshost.invalid")
                .run(context -> {
                    assertThat(context).hasSingleBean(OdpDataProvider.class);
                    Properties props = context.getBean(OdpDataProvider.class).getDestinationProperties(DESTINATION);
                    assertEquals("mshost.invalid", props.getProperty("jco.client.mshost"), "jco.client.mshost");
                });
    }

    @Test
    @DisplayName("profile ms reads JCO_CLIENT_MSSERV and JCO_CLIENT_GROUP through application-ms.properties")
    void msProfile_shouldReadMsservAndGroupFromEnvironmentVariables() {
        runner.withInitializer(new ConfigDataApplicationContextInitializer())
                .withPropertyValues(
                        "spring.profiles.active=ms",
                        "odp.services.enabled=true",
                        "JCO_CLIENT_USER=TESTUSER",
                        "JCO_CLIENT_PASSWD=test-secret",
                        "JCO_CLIENT_MSHOST=mshost.invalid",
                        "JCO_CLIENT_MSSERV=3600",
                        "JCO_CLIENT_GROUP=PUBLIC")
                .run(context -> {
                    assertThat(context).hasSingleBean(OdpDataProvider.class);
                    Properties props = context.getBean(OdpDataProvider.class).getDestinationProperties(DESTINATION);
                    assertAll(
                            () -> assertEquals("3600", props.getProperty("jco.client.msserv"), "jco.client.msserv"),
                            () -> assertEquals("PUBLIC", props.getProperty("jco.client.group"), "jco.client.group"));
                });
    }
}
