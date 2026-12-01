package com.eadx.bol.odptokafka.app.config;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.springframework.core.env.MutablePropertySources;
import org.springframework.core.env.PropertiesPropertySource;
import org.springframework.core.env.PropertySourcesPropertyResolver;
import org.springframework.core.env.SystemEnvironmentPropertySource;
import org.springframework.core.io.ClassPathResource;
import org.springframework.core.io.support.PropertiesLoaderUtils;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Every environment variable name the README has documented still sets its property after the keys were renamed to
 * kebab-case: the shipped properties files are stacked the way the application imports them (runtime.properties,
 * the {@code ms} profile, generated.properties, common.properties) under a system-environment source that holds only
 * the variable under test, so the machine's real environment plays no part. When a key's Spring Boot name and its
 * legacy name are both set, the Spring Boot name wins.
 */
class LegacyEnvNamesTest {

    private static final String[] FILES = {
            "runtime.properties", "application-ms.properties", "generated.properties", "common.properties"};

    @ParameterizedTest(name = "{0} sets {1}")
    @CsvSource({
            "BOL_SERVER_PORT, server.port",
            "BOL_BASIC_AUTH_USERNAME, application.basic.auth.username",
            "BOL_BASIC_AUTH_PASSWORD, application.basic.auth.password",
            "BOL_BASIC_AUTH_READ_USERNAME, application.basic.auth.read.username",
            "BOL_BASIC_AUTH_READ_PASSWORD, application.basic.auth.read.password",
            "BOL_CORS_ALLOWED_ORIGINS, application.cors.allowed-origins",
            "S4_SCHEDULER_ENABLED, s4.scheduler.enabled",
            "SCHEDULERS_ENABLED, schedulers.enabled",
            "ODP_SERVICES_ENABLED, odp.services.enabled",
            "SCHEDULER_DELAY_SECS, delta.scheduler.delay.seconds",
            "SCHEDULER_POOL_SIZE, delta.scheduler.pool.size",
            "S4_FULL_LOAD_VIEW_LIST, application.scheduler.s4.full-load-view-list",
            "S4_TASK_LIST_WEEKDAY, s4.task.list.week-day",
            "S4_TASK_LIST_EVERYDAY, s4.task.list.every-day",
            "REQUEST_MAX_FILE_SIZE, spring.servlet.multipart.max-file-size",
            "REQUEST_MAX_SIZE, spring.servlet.multipart.max-request-size",
            "STATISTICS_TABLES_EXCLUDE, s4.statistics.tables.exclude",
            "JCO_CLIENT_ASHOST, jco.client.ashost",
            "JCO_CLIENT_MSHOST, jco.client.mshost",
            "JCO_CLIENT_MSSERV, jco.client.msserv",
            "JCO_CLIENT_GROUP, jco.client.group",
            "JCO_CLIENT_USER, jco.client.user",
            "JCO_CLIENT_PASSWD, jco.client.passwd",
            "JCO_CLIENT_CLIENT, jco.client.client",
            "JCO_CLIENT_LANG, jco.client.lang",
            "JCO_CLIENT_SYSNR, jco.client.sysnr",
            "JCO_CLIENT_R3NAME, jco.client.r3name",
            "JCO_CLIENT_SNC_MODE, jco.client.snc_mode",
            "JCO_CLIENT_SNC_PARTNERNAME, jco.client.snc_partnername",
            "JCO_CLIENT_SNC_QOP, jco.client.snc_qop",
            "JCO_CLIENT_SNC_MYNAME, jco.client.snc_myname",
            "JCO_CLIENT_SNC_LIB, jco.client.snc_lib",
            "JCO_POOL_CAPACITY, jco.destination.pool_capacity",
            "JCO_PEAK_LIMIT, jco.destination.peak_limit",
            "SAP_PACKAGE_SIZE, sap.package-size-bytes",
            "KAFKA_BOOTSTRAP_SERVERS, spring.kafka.bootstrap-servers",
            "SCHEMA_REGISTRY_URL, spring.kafka.properties.schema.registry.url",
            "SAP_RETRY_MAX_ATTEMPTS, sap.retry.max-attempts"
    })
    void legacyNameSetsItsKey(String variable, String key) {
        assertThat(resolverWithEnvironment(Map.of(variable, "sentinel-" + variable)).getProperty(key))
                .as("%s sets %s", variable, key)
                .isEqualTo("sentinel-" + variable);
    }

    @Test
    @DisplayName("SERVER_PORT wins over BOL_SERVER_PORT")
    void springBootNameWinsOverLegacyName() {
        PropertySourcesPropertyResolver resolver = resolverWithEnvironment(
                Map.of("SERVER_PORT", "9001", "BOL_SERVER_PORT", "9002"));

        assertThat(resolver.getProperty("server.port")).isEqualTo("9001");
    }

    private static PropertySourcesPropertyResolver resolverWithEnvironment(Map<String, Object> environment) {
        MutablePropertySources sources = new MutablePropertySources();
        sources.addLast(new SystemEnvironmentPropertySource("systemEnvironment", environment));
        for (String file : FILES) {
            try {
                sources.addLast(new PropertiesPropertySource(file,
                        PropertiesLoaderUtils.loadProperties(new ClassPathResource(file))));
            } catch (IOException e) {
                throw new UncheckedIOException(file, e);
            }
        }
        return new PropertySourcesPropertyResolver(sources);
    }
}
