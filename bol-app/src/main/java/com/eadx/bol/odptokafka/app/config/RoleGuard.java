package com.eadx.bol.odptokafka.app.config;

import org.springframework.beans.factory.config.BeanFactoryPostProcessor;
import org.springframework.beans.factory.config.ConfigurableListableBeanFactory;
import org.springframework.context.EnvironmentAware;
import org.springframework.core.env.Environment;
import org.springframework.stereotype.Component;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;

/**
 * Fails start-up of an instance that has no role. A role is a set of values for the role flags
 * (bol/README.md "Roles"); an instance on which none of {@code s4.scheduler.enabled}, {@code schedulers.enabled}
 * and {@code odp.services.enabled} is {@code true} would do nothing, or, with the old defaults of {@code true}, would
 * silently run the S/4 schedulers.
 * <p>
 * It also fails start-up for a combination that would start but not work: {@code s4.scheduler.enabled} without
 * {@code odp.services.enabled}.
 * <p>
 * Before both checks it fails start-up for any role flag whose value is not {@code true} or {@code false} in any
 * case, or empty, and names each such env variable with its value. This is the same rule as the role beans'
 * {@code @ConditionalOnProperty(havingValue = "true")} conditions, so a value such as {@code yes}, which Spring's
 * Boolean conversion reads as true but the conditions do not match, cannot start an instance with none of its
 * role's beans.
 * <p>
 * The check runs as a bean factory post-processor, so start-up fails before any singleton (scheduler, SAP
 * connection) is created.
 */
@Component
class RoleGuard implements BeanFactoryPostProcessor, EnvironmentAware {

    private static final List<String> ROLE_FLAGS = List.of(
            "s4.scheduler.enabled", "schedulers.enabled", "odp.services.enabled");

    static final String NO_ROLE_MESSAGE = "No role set: none of S4_SCHEDULER_ENABLED, SCHEDULERS_ENABLED, "
            + "ODP_SERVICES_ENABLED is true. Set the flags of this instance's role "
            + "(bol/README.md, \"Configuration, roles and environment variables\").";

    static final String S4_SCHEDULER_WITHOUT_ODP_MESSAGE = "S4_SCHEDULER_ENABLED is true but ODP_SERVICES_ENABLED "
            + "is not: the S/4 schedulers load through the ODP services of their own instance. Set "
            + "ODP_SERVICES_ENABLED=true as well (bol/README.md, \"Configuration, roles and environment variables\").";

    static final String INVALID_VALUE_MESSAGE = "Role flags accept only true or false (in any case), or no value; "
            + "these do not: %s. Set each to true or false "
            + "(bol/README.md, \"Configuration, roles and environment variables\").";

    private Environment environment;

    @Override
    public void setEnvironment(Environment environment) {
        this.environment = environment;
    }

    @Override
    public void postProcessBeanFactory(ConfigurableListableBeanFactory beanFactory) {
        Map<String, String> values = new LinkedHashMap<>();
        ROLE_FLAGS.forEach(flag -> values.put(flag, environment.getProperty(flag)));
        List<String> invalid = values.entrySet().stream()
                .filter(entry -> !isValid(entry.getValue()))
                .map(entry -> envName(entry.getKey()) + "='" + entry.getValue() + "'")
                .toList();
        if (!invalid.isEmpty()) {
            throw new IllegalStateException(String.format(INVALID_VALUE_MESSAGE, String.join(", ", invalid)));
        }
        boolean anyRole = values.values().stream()
                .anyMatch(RoleGuard::isOn);
        if (!anyRole) {
            throw new IllegalStateException(NO_ROLE_MESSAGE);
        }
        if (isOn(values.get("s4.scheduler.enabled")) && !isOn(values.get("odp.services.enabled"))) {
            throw new IllegalStateException(S4_SCHEDULER_WITHOUT_ODP_MESSAGE);
        }
    }

    private static boolean isValid(String value) {
        return value == null || value.isEmpty() || "true".equalsIgnoreCase(value) || "false".equalsIgnoreCase(value);
    }

    private static boolean isOn(String value) {
        return "true".equalsIgnoreCase(value);
    }

    private static String envName(String flag) {
        return flag.toUpperCase(Locale.ROOT).replace('.', '_');
    }
}
