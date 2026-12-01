package com.eadx.bol.odptokafka.adapter.odp.impl;

import com.eadx.bol.odptokafka.adapter.odp.OdpDataProvider;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.annotation.ComponentScan;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.FilterType;
import org.springframework.context.annotation.Import;
import org.springframework.core.NestedExceptionUtils;
import org.springframework.core.env.MutablePropertySources;
import org.springframework.core.env.StandardEnvironment;
import org.springframework.core.io.ClassPathResource;
import org.springframework.core.io.support.ResourcePropertySource;

import java.io.IOException;
import java.io.UncheckedIOException;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The start-up check of the SAP settings: an instance with ODP services enabled stops before any JCo
 * call when a required SAP setting is empty, and the message names each empty variable, never a value. The
 * provider wiring is created by Spring from configuration properties; no connection is opened and nothing is
 * registered with JCo. Every host is a reserved {@code .invalid} name that can never resolve. The two cases on
 * the shipped file read the real {@code common.properties} without the machine's environment.
 */
class SapSettingsGuardTest {

    private final ApplicationContextRunner runner = SapTestSettings.runner(GuardedProviderScan.class)
            .withPropertyValues(SapTestSettings.common());

    private final ApplicationContextRunner shippedFile = new ApplicationContextRunner()
            .withUserConfiguration(GuardedProviderScan.class)
            .withPropertyValues("odp.services.enabled=true", "odp.connection.wait.ms=120000")
            .withInitializer(context -> {
                MutablePropertySources sources = context.getEnvironment().getPropertySources();
                // the machine's own environment and system properties would fill the file's ${VAR:default} placeholders
                sources.remove(StandardEnvironment.SYSTEM_ENVIRONMENT_PROPERTY_SOURCE_NAME);
                sources.remove(StandardEnvironment.SYSTEM_PROPERTIES_PROPERTY_SOURCE_NAME);
                try {
                    sources.addLast(new ResourcePropertySource("common.properties",
                            new ClassPathResource("common.properties")));
                } catch (IOException e) {
                    throw new UncheckedIOException("properties file common.properties", e);
                }
            });

    @Test
    @DisplayName("an empty jco.client.user with ODP services fails start-up naming JCO_CLIENT_USER")
    void emptyUser_withOdpServices_shouldFailStartupNamingVariable() {
        runner.withPropertyValues("jco.client.user=")
                .run(context -> {
                    assertThat(context).hasFailed();
                    String message = NestedExceptionUtils.getMostSpecificCause(context.getStartupFailure()).getMessage();
                    assertThat(message).contains("JCO_CLIENT_USER").doesNotContain("test-secret");
                });
    }

    @Test
    @DisplayName("an empty jco.client.user without ODP services starts")
    void emptyUser_withoutOdpServices_shouldStart() {
        runner.withPropertyValues("jco.client.user=", "odp.services.enabled=false")
                .run(context -> assertThat(context).hasNotFailed());
    }

    @Test
    @DisplayName("profile ms with empty host and service fails start-up naming JCO_CLIENT_MSHOST and JCO_CLIENT_MSSERV")
    void msProfile_withEmptyHostAndService_shouldFailStartupNamingBoth() {
        runner.withPropertyValues("spring.profiles.active=ms", "jco.client.mshost=", "jco.client.msserv=")
                .run(context -> {
                    assertThat(context).hasFailed();
                    String message = NestedExceptionUtils.getMostSpecificCause(context.getStartupFailure()).getMessage();
                    assertThat(message).contains("JCO_CLIENT_MSHOST", "JCO_CLIENT_MSSERV")
                            .doesNotContain("JCO_CLIENT_ASHOST");
                });
    }

    @Test
    @DisplayName("complete SAP settings start the provider")
    void completeSettings_shouldStartProvider() {
        runner.run(context -> assertThat(context).hasSingleBean(OdpDataProvider.class));
    }

    @Test
    @DisplayName("common.properties with JCO_CLIENT_CLIENT unset and ODP services fails start-up naming JCO_CLIENT_CLIENT")
    void shippedFile_withClientUnset_shouldFailStartupNamingClient() {
        shippedFile.withPropertyValues("JCO_CLIENT_USER=TESTUSER", "JCO_CLIENT_PASSWD=test-secret",
                        "JCO_CLIENT_ASHOST=ashost.invalid", "JCO_CLIENT_SYSNR=00")
                .run(context -> {
                    assertThat(context).hasFailed();
                    String message = NestedExceptionUtils.getMostSpecificCause(context.getStartupFailure()).getMessage();
                    assertThat(message).contains("JCO_CLIENT_CLIENT").doesNotContain("test-secret");
                });
    }

    @Test
    @DisplayName("common.properties with JCO_CLIENT_SYSNR unset and ODP services fails start-up naming JCO_CLIENT_SYSNR")
    void shippedFile_withSysnrUnset_shouldFailStartupNamingSysnr() {
        shippedFile.withPropertyValues("JCO_CLIENT_USER=TESTUSER", "JCO_CLIENT_PASSWD=test-secret",
                        "JCO_CLIENT_ASHOST=ashost.invalid", "JCO_CLIENT_CLIENT=001")
                .run(context -> {
                    assertThat(context).hasFailed();
                    String message = NestedExceptionUtils.getMostSpecificCause(context.getStartupFailure()).getMessage();
                    assertThat(message).contains("JCO_CLIENT_SYSNR").doesNotContain("test-secret");
                });
    }

    @Configuration
    @Import(SapTestSettings.ProviderScan.class)
    @ComponentScan(basePackageClasses = SapSettingsGuard.class, useDefaultFilters = false,
            includeFilters = @ComponentScan.Filter(type = FilterType.ASSIGNABLE_TYPE, classes = SapSettingsGuard.class))
    static class GuardedProviderScan {
    }
}
