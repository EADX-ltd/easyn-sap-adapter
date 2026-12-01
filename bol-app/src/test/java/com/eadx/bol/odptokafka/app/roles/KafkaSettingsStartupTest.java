package com.eadx.bol.odptokafka.app.roles;

import com.eadx.bol.odptokafka.app.roles.RoleStartup.Startup;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.context.ApplicationContextInitializer;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.core.NestedExceptionUtils;
import org.springframework.core.env.MapPropertySource;
import org.springframework.core.env.MutablePropertySources;
import org.springframework.core.env.StandardEnvironment;
import org.springframework.core.env.SystemEnvironmentPropertySource;
import org.springframework.util.StringUtils;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Set;
import java.util.function.Predicate;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Starts the whole application as deployed with a Kafka variable missing (bol/README.md "Configuration, roles and
 * environment variables"): the start-up fails naming the variable and its key instead of connecting to a default
 * address.
 * <p>
 * Not a {@code @SpringBootTest}, for the reason given in {@link NoRoleStartupTest}, whose boundaries it reuses.
 * The process environment is copied without its Kafka and schema-registry variables, so the result does not depend
 * on what the shell that runs the build exports.
 */
class KafkaSettingsStartupTest {

    /** Role flags and SAP settings of the idle s4 role. */
    private static final String[] ROLE = RoleProperties.s4Idle();

    /** The keys of KAFKA_BOOTSTRAP_SERVERS and SCHEMA_REGISTRY_URL, the Kafka settings every role requires. */
    private static final Set<String> REQUIRED_KEYS =
            Set.of("spring.kafka.bootstrap-servers", "spring.kafka.properties.schema.registry.url");

    @Test
    @DisplayName("a start-up without KAFKA_BOOTSTRAP_SERVERS fails naming the variable")
    void withoutBootstrapServersFailsStartup() {
        Startup startup = startWithout(key -> key.contains("bootstrap"), ROLE);

        try (ConfigurableApplicationContext ignored = startup.context()) {
            assertThat(startup.failure()).as("start-up without KAFKA_BOOTSTRAP_SERVERS").isNotNull();
        }
        assertThat(NestedExceptionUtils.getMostSpecificCause(startup.failure()))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("Kafka settings missing: KAFKA_BOOTSTRAP_SERVERS"
                        + " (spring.kafka.bootstrap-servers). Set them");
    }

    @Test
    @DisplayName("a start-up without SCHEMA_REGISTRY_URL fails naming the variable")
    void withoutSchemaRegistryFailsStartup() {
        Startup startup = startWithout(key -> key.contains("schema.registry.url"), ROLE);

        try (ConfigurableApplicationContext ignored = startup.context()) {
            assertThat(startup.failure()).as("start-up without SCHEMA_REGISTRY_URL").isNotNull();
        }
        assertThat(NestedExceptionUtils.getMostSpecificCause(startup.failure()))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("Kafka settings missing: SCHEMA_REGISTRY_URL"
                        + " (spring.kafka.properties.schema.registry.url). Set them");
    }

    @Test
    @DisplayName("a start-up with only KAFKA_BOOTSTRAP_SERVERS and SCHEMA_REGISTRY_URL set starts")
    void withOnlyTheRequiredKafkaKeysStarts() {
        Startup startup = startWithout(key -> key.startsWith("spring.kafka.") && !REQUIRED_KEYS.contains(key), ROLE);

        try (ConfigurableApplicationContext context = startup.context()) {
            assertThat(startup.failure()).as("start-up with only the required Kafka keys set").isNull();
            assertThat(REQUIRED_KEYS)
                    .as("the required Kafka keys set in the started context")
                    .allMatch(key -> StringUtils.hasText(context.getEnvironment().getProperty(key)));
        }
    }

    @Test
    @DisplayName("a start-up with every Kafka variable set starts")
    void withEveryKafkaVariableStarts() {
        Startup startup = startWithout(key -> false, ROLE);

        try (ConfigurableApplicationContext context = startup.context()) {
            assertThat(startup.failure()).as("start-up with every Kafka variable set").isNull();
            assertThat(context).as("the started context").isNotNull();
        }
    }

    /** Starts the application through {@link RoleStartup} without Kafka variables in the process environment. */
    private static Startup startWithout(Predicate<String> dropped, String... roleProperties) {
        return RoleStartup.startWithout(dropped, new WithoutKafkaVariables(), roleProperties);
    }

    /**
     * Replaces the process environment with a copy that has no Kafka or schema-registry variable, and the JVM system
     * properties with a copy that has no {@code spring.kafka.*} key: an embedded broker started by another test of
     * the same JVM leaves {@code spring.kafka.bootstrap-servers} set as a system property.
     */
    static final class WithoutKafkaVariables implements ApplicationContextInitializer<ConfigurableApplicationContext> {

        @Override
        public void initialize(ConfigurableApplicationContext context) {
            MutablePropertySources sources = context.getEnvironment().getPropertySources();
            String environmentName = StandardEnvironment.SYSTEM_ENVIRONMENT_PROPERTY_SOURCE_NAME;
            if (sources.get(environmentName) instanceof MapPropertySource environment) {
                sources.replace(environmentName, new SystemEnvironmentPropertySource(environmentName, without(
                        environment.getSource(),
                        key -> key.startsWith("KAFKA_") || key.startsWith("SCHEMA_REGISTRY_")
                                || key.startsWith("SPRING_KAFKA_"))));
            }
            String systemName = StandardEnvironment.SYSTEM_PROPERTIES_PROPERTY_SOURCE_NAME;
            if (sources.get(systemName) instanceof MapPropertySource system) {
                sources.replace(systemName, new MapPropertySource(systemName,
                        without(system.getSource(), key -> key.startsWith("spring.kafka."))));
            }
        }

        private static Map<String, Object> without(Map<String, Object> source, Predicate<String> dropped) {
            Map<String, Object> copy = new LinkedHashMap<>();
            source.forEach((key, value) -> {
                if (!dropped.test(key)) {
                    copy.put(key, value);
                }
            });
            return copy;
        }
    }
}
