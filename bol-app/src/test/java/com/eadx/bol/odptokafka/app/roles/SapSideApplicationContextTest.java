package com.eadx.bol.odptokafka.app.roles;

import com.eadx.bol.odptokafka.adapter.tasks.slot.LoadListener;
import com.eadx.bol.odptokafka.app.SapPlaceholders;
import com.eadx.bol.odptokafka.app.roles.RoleStartup.Startup;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.context.ConfigurableApplicationContext;

import java.util.Arrays;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Starts the SAP-side application as deployed, in the s4 role, and checks the listener and start-up guards it holds.
 * <p>
 * Not a {@code @SpringBootTest}, for the reason given in {@link NoRoleStartupTest}, whose boundaries it reuses
 * through {@link RoleStartup}: no SAP system or broker is contacted.
 */
class SapSideApplicationContextTest {

    @Test
    @DisplayName("the SAP-side application holds no load listener bean, so slot loads keep the default listener")
    void holdsNoLoadListenerBean() {
        Startup startup = RoleStartup.start(RoleProperties.s4());

        try (ConfigurableApplicationContext context = startup.context()) {
            assertThat(startup.failure()).as("start-up of the SAP-side application in the s4 role").isNull();
            assertThat(context.getBeansOfType(LoadListener.class))
                    .as("the load listener beans of the SAP-side application")
                    .isEmpty();
        }
    }

    @Test
    @DisplayName("the SAP-side application starts with monitoring on and holds exactly the SAP, Kafka and role guards")
    void holdsExactlyTheSapKafkaAndRoleGuards() {
        Startup startup = RoleStartup.start(SapPlaceholders.with(RoleProperties.S4_SCHEDULER_ON,
                RoleProperties.SCHEDULERS_ON, RoleProperties.ODP_SERVICES_ON, RoleProperties.MONITORING_ON));

        try (ConfigurableApplicationContext context = startup.context()) {
            assertThat(startup.failure())
                    .as("start-up of the SAP-side application with monitoring on and only the SAP-side settings")
                    .isNull();
            assertThat(Arrays.stream(context.getBeanDefinitionNames()).filter(name -> name.endsWith("Guard")))
                    .as("the start-up guards of the SAP-side application")
                    .containsExactlyInAnyOrder("kafkaSettingsGuard", "roleGuard",
                            "com.eadx.bol.odptokafka.adapter.odp.impl.SapSettingsGuard");
        }
    }
}
