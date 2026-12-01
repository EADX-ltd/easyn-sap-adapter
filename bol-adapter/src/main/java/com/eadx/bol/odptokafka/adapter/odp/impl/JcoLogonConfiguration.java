package com.eadx.bol.odptokafka.adapter.odp.impl;

import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Profile;

/**
 * Picks the JCo logon of {@link OdpDataProviderImpl} by profile: message-server logon with profile
 * {@code ms}, application-server logon otherwise.
 */
@Configuration
@ConditionalOnProperty(name = "odp.services.enabled", havingValue = "true")
@EnableConfigurationProperties(JcoClientProperties.class)
public class JcoLogonConfiguration {

    @Bean
    @Profile("!ms")
    JcoLogon applicationServerLogon(JcoClientProperties client) {
        return new JcoLogon.ApplicationServer(client.ashost());
    }

    @Bean
    @Profile("ms")
    JcoLogon messageServerLogon(JcoClientProperties client) {
        return new JcoLogon.MessageServer(client.mshost(), client.msserv(), client.group());
    }
}
