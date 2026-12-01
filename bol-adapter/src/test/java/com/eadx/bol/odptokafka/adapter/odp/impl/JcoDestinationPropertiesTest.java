package com.eadx.bol.odptokafka.adapter.odp.impl;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.core.env.MapPropertySource;
import org.springframework.core.env.MutablePropertySources;
import org.springframework.core.env.PropertySourcesPropertyResolver;

import java.util.Map;
import java.util.Properties;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

/**
 * The JCo destination properties the provider builds for both logons. Only the constructor and
 * {@code getDestinationProperties} are used: no connection is opened and nothing is
 * registered with JCo, so no SAP system is reached. The host is a reserved {@code .invalid}
 * name that can never resolve.
 */
class JcoDestinationPropertiesTest {

    private static final String DESTINATION = "ABAP_AS_WITHOUT_POOL";
    private static final String CLASSIC_LOOKUPS = "jco.destination.repository_roundtrip_optimization";

    @Test
    @DisplayName("L1-18 application-server logon sets client, user, language, system number, host and classic repository lookups")
    void applicationServerLogon_shouldSetLogonPropertiesAndClassicLookups() {
        OdpDataProviderImpl provider = provider("TST", new JcoLogon.ApplicationServer("ashost.invalid"));

        Properties props = provider.getDestinationProperties(DESTINATION);

        assertAll(
                () -> assertEquals("001", props.getProperty("jco.client.client"), "jco.client.client"),
                () -> assertEquals("TESTUSER", props.getProperty("jco.client.user"), "jco.client.user"),
                () -> assertEquals("EN", props.getProperty("jco.client.lang"), "jco.client.lang"),
                () -> assertEquals("00", props.getProperty("jco.client.sysnr"), "jco.client.sysnr"),
                () -> assertEquals("ashost.invalid", props.getProperty("jco.client.ashost"), "jco.client.ashost"),
                () -> assertNull(props.getProperty("jco.client.mshost"), "jco.client.mshost"),
                () -> assertEquals("0", props.getProperty(CLASSIC_LOOKUPS), CLASSIC_LOOKUPS));
    }

    @Test
    @DisplayName("L1-18 message-server logon sets client, user, language, system number, message server, group and classic repository lookups")
    void messageServerLogon_shouldSetLogonPropertiesAndClassicLookups() {
        OdpDataProviderImpl provider = provider("TST",
                new JcoLogon.MessageServer("mshost.invalid", "sapmsTST", "PUBLIC"));

        Properties props = provider.getDestinationProperties(DESTINATION);

        assertAll(
                () -> assertEquals("001", props.getProperty("jco.client.client"), "jco.client.client"),
                () -> assertEquals("TESTUSER", props.getProperty("jco.client.user"), "jco.client.user"),
                () -> assertEquals("EN", props.getProperty("jco.client.lang"), "jco.client.lang"),
                () -> assertEquals("00", props.getProperty("jco.client.sysnr"), "jco.client.sysnr"),
                () -> assertEquals("mshost.invalid", props.getProperty("jco.client.mshost"), "jco.client.mshost"),
                () -> assertEquals("sapmsTST", props.getProperty("jco.client.msserv"), "jco.client.msserv"),
                () -> assertEquals("PUBLIC", props.getProperty("jco.client.group"), "jco.client.group"),
                () -> assertNull(props.getProperty("jco.client.ashost"), "jco.client.ashost"),
                () -> assertEquals("0", props.getProperty(CLASSIC_LOOKUPS), CLASSIC_LOOKUPS));
    }

    @Test
    @DisplayName("a blank system name sets no jco.client.r3name, a set one is kept")
    void blankSystemName_shouldSetNoR3name() {
        Properties blank = provider("", new JcoLogon.ApplicationServer("ashost.invalid"))
                .getDestinationProperties(DESTINATION);
        Properties set = provider("TST", new JcoLogon.ApplicationServer("ashost.invalid"))
                .getDestinationProperties(DESTINATION);

        assertAll(
                () -> assertNull(blank.getProperty("jco.client.r3name"), "jco.client.r3name"),
                () -> assertEquals("TST", set.getProperty("jco.client.r3name"), "jco.client.r3name"));
    }

    @Test
    @DisplayName("a set jco.client.snc_sso reaches the destination, an unset one sets no jco.client.snc_sso")
    void sncSso_shouldBeSentOnlyWhenSet() {
        Properties set = provider("TST", new JcoLogon.ApplicationServer("ashost.invalid"),
                Map.of("jco.client.snc_sso", "0")).getDestinationProperties(DESTINATION);
        Properties unset = provider("TST", new JcoLogon.ApplicationServer("ashost.invalid"))
                .getDestinationProperties(DESTINATION);

        assertAll(
                () -> assertEquals("0", set.getProperty("jco.client.snc_sso"), "jco.client.snc_sso"),
                () -> assertNull(unset.getProperty("jco.client.snc_sso"), "jco.client.snc_sso"));
    }

    /** A provider built by its Spring constructor from the settings records, with no optional settings. */
    private static OdpDataProviderImpl provider(String r3name, JcoLogon logon) {
        return provider(r3name, logon, Map.of());
    }

    /** A provider built by its Spring constructor from the settings records, with the given optional settings. */
    private static OdpDataProviderImpl provider(String r3name, JcoLogon logon, Map<String, Object> optionalSettings) {
        MutablePropertySources sources = new MutablePropertySources();
        sources.addLast(new MapPropertySource("optional", optionalSettings));
        return new OdpDataProviderImpl(
                new JcoClientProperties("001", "TESTUSER", "test-secret", "EN", "00", r3name, null, null, null, null),
                logon,
                new OdpProperties(new OdpProperties.Connection(new OdpProperties.Wait(120000L)),
                        new OdpProperties.Load(null), new OdpProperties.Services(null)),
                new PropertySourcesPropertyResolver(sources));
    }
}
