package com.eadx.bol.odptokafka.app.config;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.ApplicationContext;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.NestedExceptionUtils;
import org.springframework.core.env.MapPropertySource;

import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Role flag values: {@link RoleGuard} accepts only {@code true} or {@code false} in any case, or no value,
 * the same rule as the role beans' {@code @ConditionalOnProperty(havingValue = "true")}; any other value stops
 * start-up with a message naming the env variable and the value it holds. The guard runs for real in an
 * {@link ApplicationContextRunner} beside one bean per flag gated the way the role beans are.
 */
class RoleGuardFlagValueTest {

    /** Role flag property and the env variable that sets it (runtime.properties, bol/README.md "Roles"). */
    private static final Map<String, String> ENV_NAMES = Map.of(
            "s4.scheduler.enabled", "S4_SCHEDULER_ENABLED",
            "schedulers.enabled", "SCHEDULERS_ENABLED",
            "odp.services.enabled", "ODP_SERVICES_ENABLED");

    private static final String[] REJECTED = {"on", "1", "0", "no", "tru", " "};

    @Test
    @DisplayName("ODP_SERVICES_ENABLED=yes and S4_SCHEDULER_ENABLED=yes stop start-up naming "
            + "ODP_SERVICES_ENABLED and yes")
    void yesOnOdpAndS4SchedulerStopsStartUp() {
        Map<String, Object> flags = new LinkedHashMap<>();
        flags.put("s4.scheduler.enabled", "yes");
        flags.put("odp.services.enabled", "yes");
        flags.put("schedulers.enabled", "false");

        runner(flags).run(context -> {
            assertThat(context.getStartupFailure())
                    .as("start-up failure with ODP_SERVICES_ENABLED=yes and S4_SCHEDULER_ENABLED=yes; "
                            + "gated ODP bean present: %s",
                            context.getStartupFailure() == null && context.containsBean("odpGated"))
                    .isNotNull();
            assertThat(NestedExceptionUtils.getMostSpecificCause(context.getStartupFailure()))
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessageContainingAll("ODP_SERVICES_ENABLED", "yes");
        });
    }

    @Test
    @DisplayName("the role guard leaves MONITORING_ENABLED to the monitoring guard")
    void roleGuardLeavesMonitoringToTheMonitoringGuard() {
        Map<String, Object> flags = new LinkedHashMap<>();
        flags.put("s4.scheduler.enabled", "true");
        flags.put("odp.services.enabled", "true");
        flags.put("schedulers.enabled", "false");
        flags.put("monitoring.enabled", "yes");

        runner(flags).run(context -> assertThat(context.getStartupFailure())
                .as("start-up failure of the role guard alone with MONITORING_ENABLED=yes")
                .isNull());
    }

    static Stream<Arguments> rejectedValues() {
        return ENV_NAMES.keySet().stream().sorted()
                .flatMap(flag -> Stream.of(REJECTED).map(value -> Arguments.of(flag, value)));
    }

    @ParameterizedTest(name = "{0}={1} stops start-up")
    @MethodSource("rejectedValues")
    @DisplayName("a role flag other than true or false stops start-up naming the variable and the value")
    void valueOtherThanTrueOrFalseStopsStartUp(String flag, String value) {
        Map<String, Object> flags = new LinkedHashMap<>();
        ENV_NAMES.keySet().forEach(name -> flags.put(name, "true"));
        flags.put(flag, value);

        runner(flags).run(context -> {
            assertThat(context.getStartupFailure())
                    .as("start-up failure with a rejected value of %s", flag)
                    .isNotNull();
            assertThat(NestedExceptionUtils.getMostSpecificCause(context.getStartupFailure()))
                    .as("most specific cause of the start-up failure for %s", flag)
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining(ENV_NAMES.get(flag) + "='" + value + "'");
        });
    }

    static Stream<Arguments> acceptedSpellings() {
        return Stream.of(
                Arguments.of("loading role: all three flags TRUE",
                        roleFlags("TRUE", "TRUE", "TRUE"),
                        roleFlags("true", "true", "true"),
                        Set.of("s4Gated", "schedulersGated", "odpGated")),
                Arguments.of("web role: odp.services.enabled TRUE, the other two False",
                        roleFlags("False", "False", "TRUE"),
                        roleFlags("false", "false", "true"),
                        Set.of("odpGated")));
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("acceptedSpellings")
    @DisplayName("TRUE and False are accepted and give the same beans as true and false")
    void mixedCaseTrueAndFalseGiveTheSameBeansAsLowerCase(String role, Map<String, Object> mixedCase,
            Map<String, Object> lowerCase, Set<String> expectedBeans) {
        Set<String> mixedCaseBeans = new HashSet<>();
        Set<String> lowerCaseBeans = new HashSet<>();

        runner(mixedCase).run(context -> {
            assertThat(context.getStartupFailure()).as("start-up failure of the %s run", role).isNull();
            mixedCaseBeans.addAll(gatedBeans(context));
        });
        runner(lowerCase).run(context -> {
            assertThat(context.getStartupFailure()).as("start-up failure of the lowercase run of the %s", role)
                    .isNull();
            lowerCaseBeans.addAll(gatedBeans(context));
        });

        assertThat(mixedCaseBeans).as("gated beans of the %s run", role).isEqualTo(expectedBeans);
        assertThat(mixedCaseBeans).as("gated beans of the %s run against the lowercase run", role)
                .isEqualTo(lowerCaseBeans);
    }

    private static Map<String, Object> roleFlags(String s4Scheduler, String schedulers, String odpServices) {
        Map<String, Object> flags = new LinkedHashMap<>();
        flags.put("s4.scheduler.enabled", s4Scheduler);
        flags.put("schedulers.enabled", schedulers);
        flags.put("odp.services.enabled", odpServices);
        return flags;
    }

    private static Set<String> gatedBeans(ApplicationContext context) {
        return Stream.of("s4Gated", "schedulersGated", "odpGated")
                .filter(context::containsBean)
                .collect(Collectors.toSet());
    }

    private static ApplicationContextRunner runner(Map<String, Object> flags) {
        return new ApplicationContextRunner()
                .withUserConfiguration(RoleGuard.class, GatedBeans.class)
                // added first and not through withPropertyValues, which trims values: a value of spaces must
                // reach the guard as it is
                .withInitializer(ctx -> ctx.getEnvironment().getPropertySources()
                        .addFirst(new MapPropertySource("role-flags", flags)));
    }

    /** One bean per role flag, gated the way the role beans are. */
    @Configuration(proxyBeanMethods = false)
    static class GatedBeans {

        @Bean
        @ConditionalOnProperty(name = "s4.scheduler.enabled", havingValue = "true")
        String s4Gated() {
            return "s4Gated";
        }

        @Bean
        @ConditionalOnProperty(name = "schedulers.enabled", havingValue = "true")
        String schedulersGated() {
            return "schedulersGated";
        }

        @Bean
        @ConditionalOnProperty(name = "odp.services.enabled", havingValue = "true")
        String odpGated() {
            return "odpGated";
        }
    }
}
