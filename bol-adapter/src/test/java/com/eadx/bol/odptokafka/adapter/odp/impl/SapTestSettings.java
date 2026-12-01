package com.eadx.bol.odptokafka.adapter.odp.impl;

import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.ApplicationContextInitializer;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.context.annotation.ComponentScan;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.FilterType;
import org.springframework.core.env.MapPropertySource;
import org.springframework.core.env.MutablePropertySources;
import org.springframework.core.env.StandardEnvironment;
import org.springframework.core.env.SystemEnvironmentPropertySource;

import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Shared fixture of the SAP settings tests of bol-adapter: the common {@code jco.client.*} values, the scan that
 * creates the provider classes, and a context runner whose process environment holds no {@code JCO_*} variable, so
 * the result does not depend on what the shell that runs the build exports. Every host is a reserved
 * {@code .invalid} name that can never resolve. Public because {@code retry.SapRetryWiringTest} uses it too.
 */
public final class SapTestSettings {

    private static final String[] COMMON = {
            "odp.services.enabled=true",
            "jco.client.client=001",
            "jco.client.user=TESTUSER",
            "jco.client.passwd=test-secret",
            "jco.client.lang=EN",
            "jco.client.sysnr=00",
            "jco.client.r3name=TST",
            "jco.client.msserv=sapmsTST",
            "jco.client.group=PUBLIC",
            "jco.client.ashost=ashost.invalid",
            "jco.client.mshost=mshost.invalid",
            "odp.connection.wait.ms=120000"};

    private SapTestSettings() {
    }

    /**
     * The common SAP settings as {@code key=value} pairs.
     *
     * @return a copy, so no test can change the shared values
     */
    public static String[] common() {
        return COMMON.clone();
    }

    /**
     * A context runner with the given configurations whose process environment holds no {@code JCO_*} variable.
     *
     * @param configurations the user configurations of the context
     * @return the runner
     */
    public static ApplicationContextRunner runner(Class<?>... configurations) {
        return new ApplicationContextRunner()
                .withInitializer(new WithoutJcoVariables())
                .withUserConfiguration(configurations);
    }

    /** Creates the SAP data provider and its JCo logon configuration, and nothing else of bol-adapter. */
    @Configuration
    @ComponentScan(basePackageClasses = OdpDataProviderImpl.class, useDefaultFilters = false,
            includeFilters = @ComponentScan.Filter(type = FilterType.REGEX,
                    pattern = ".*\\.odp\\.impl\\.(OdpDataProviderImpl|JcoLogonConfiguration)"))
    public static class ProviderScan {
    }

    /** Replaces the process environment with a copy that has no variable whose name starts with {@code JCO_}. */
    static final class WithoutJcoVariables implements ApplicationContextInitializer<ConfigurableApplicationContext> {

        @Override
        public void initialize(ConfigurableApplicationContext context) {
            MutablePropertySources sources = context.getEnvironment().getPropertySources();
            String environmentName = StandardEnvironment.SYSTEM_ENVIRONMENT_PROPERTY_SOURCE_NAME;
            if (sources.get(environmentName) instanceof MapPropertySource environment) {
                Map<String, Object> copy = new LinkedHashMap<>();
                environment.getSource().forEach((key, value) -> {
                    if (!key.startsWith("JCO_")) {
                        copy.put(key, value);
                    }
                });
                sources.replace(environmentName, new SystemEnvironmentPropertySource(environmentName, copy));
            }
        }
    }
}
