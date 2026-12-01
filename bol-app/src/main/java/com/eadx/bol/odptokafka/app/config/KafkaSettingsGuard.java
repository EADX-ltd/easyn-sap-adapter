package com.eadx.bol.odptokafka.app.config;

import org.springframework.beans.factory.config.BeanFactoryPostProcessor;
import org.springframework.beans.factory.config.ConfigurableListableBeanFactory;
import org.springframework.context.EnvironmentAware;
import org.springframework.core.env.Environment;
import org.springframework.stereotype.Component;
import org.springframework.util.StringUtils;

import java.util.Map;
import java.util.stream.Collectors;

/**
 * Fails start-up of every instance when a required Kafka setting is blank. Every role creates Kafka clients
 * (producers for loads and CSV import), and the settings have no default: without the check, a missing
 * {@code KAFKA_BOOTSTRAP_SERVERS} would surface later as a client configuration or connection error, not as a
 * missing setting.
 * <p>
 * Required are the broker address and the schema registry address. The message names each
 * blank setting by its variable and its property, never by a value.
 * <p>
 * Like {@link RoleGuard}, the check runs as a bean factory post-processor, so start-up fails before any singleton,
 * the Kafka clients included, is created.
 */
@Component
class KafkaSettingsGuard implements BeanFactoryPostProcessor, EnvironmentAware {

    private static final Map<String, String> REQUIRED = Map.of(
            "KAFKA_BOOTSTRAP_SERVERS", "spring.kafka.bootstrap-servers",
            "SCHEMA_REGISTRY_URL", "spring.kafka.properties.schema.registry.url");

    private Environment environment;

    @Override
    public void setEnvironment(Environment environment) {
        this.environment = environment;
    }

    @Override
    public void postProcessBeanFactory(ConfigurableListableBeanFactory beanFactory) {
        String missing = REQUIRED.entrySet().stream()
                .filter(setting -> !StringUtils.hasText(environment.getProperty(setting.getValue())))
                .map(setting -> setting.getKey() + " (" + setting.getValue() + ")")
                .sorted()
                .collect(Collectors.joining(", "));
        if (!missing.isEmpty()) {
            throw new IllegalStateException("Kafka settings missing: " + missing
                    + ". Set them (bol/README.md, \"Configuration, roles and environment variables\").");
        }
    }
}
