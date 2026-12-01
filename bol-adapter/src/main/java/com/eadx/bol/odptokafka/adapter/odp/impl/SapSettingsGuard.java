package com.eadx.bol.odptokafka.adapter.odp.impl;

import org.springframework.beans.factory.config.BeanFactoryPostProcessor;
import org.springframework.beans.factory.config.ConfigurableListableBeanFactory;
import org.springframework.context.EnvironmentAware;
import org.springframework.core.env.Environment;
import org.springframework.core.env.Profiles;
import org.springframework.stereotype.Component;
import org.springframework.util.StringUtils;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.stream.Collectors;

/**
 * Fails start-up of an instance with {@code odp.services.enabled=true} when a required SAP setting is empty.
 * Without the check, an empty host or user would surface only at the first JCo connect, after every
 * retry back-off of the connection wait.
 * <p>
 * The required settings are those no JCo logon can do without: client, user, password, system number and the
 * logon host. The host is the application server ({@code JCO_CLIENT_ASHOST}) or, with profile {@code ms}, the
 * message server and its service ({@code JCO_CLIENT_MSHOST}, {@code JCO_CLIENT_MSSERV}); the logon group stays
 * optional. The message names each empty setting by its variable and its property, never by a value.
 * <p>
 * The check runs as a bean factory post-processor, so start-up fails before any singleton, the JCo provider
 * included, is created and before any JCo call.
 */
@Component
public class SapSettingsGuard implements BeanFactoryPostProcessor, EnvironmentAware {

    private Environment environment;

    private static Map<String, String> requiredSettings(boolean messageServer) {
        Map<String, String> required = new LinkedHashMap<>();
        required.put("JCO_CLIENT_CLIENT", "jco.client.client");
        required.put("JCO_CLIENT_USER", "jco.client.user");
        required.put("JCO_CLIENT_PASSWD", "jco.client.passwd");
        required.put("JCO_CLIENT_SYSNR", "jco.client.sysnr");
        if (messageServer) {
            required.put("JCO_CLIENT_MSHOST", "jco.client.mshost");
            required.put("JCO_CLIENT_MSSERV", "jco.client.msserv");
        } else {
            required.put("JCO_CLIENT_ASHOST", "jco.client.ashost");
        }
        return required;
    }

    /**
     * Receives the environment the SAP settings are read from.
     *
     * @param environment the application environment
     */
    @Override
    public void setEnvironment(Environment environment) {
        this.environment = environment;
    }

    /**
     * Checks the SAP settings when ODP services are enabled and fails start-up naming each empty one.
     *
     * @param beanFactory the bean factory, not used
     * @throws IllegalStateException when a required SAP setting is empty while ODP services are enabled
     */
    @Override
    public void postProcessBeanFactory(ConfigurableListableBeanFactory beanFactory) {
        if (!environment.getProperty("odp.services.enabled", Boolean.class, false)) {
            return;
        }
        boolean messageServer = environment.acceptsProfiles(Profiles.of("ms"));
        String missing = requiredSettings(messageServer).entrySet().stream()
                .filter(setting -> !StringUtils.hasText(environment.getProperty(setting.getValue())))
                .map(setting -> setting.getKey() + " (" + setting.getValue() + ")")
                .collect(Collectors.joining(", "));
        if (!missing.isEmpty()) {
            throw new IllegalStateException("SAP settings missing while ODP_SERVICES_ENABLED is true: " + missing
                    + ". Set them (bol/README.md, \"Configuration, roles and environment variables\").");
        }
    }
}
