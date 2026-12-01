package com.eadx.bol.odptokafka.app.roles;

import com.eadx.bol.odptokafka.adapter.probe.StrayAdapterComponent;
import com.eadx.bol.odptokafka.app.roles.RoleStartup.Startup;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.context.ConfigurableApplicationContext;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Starts the whole application in the web role and checks that {@link StrayAdapterComponent}, a {@code @Component}
 * placed in the adapter package of this test source set, is not a bean: the library auto-configuration
 * imports its classes explicitly and scans no package. Boundaries as in {@link NoRoleStartupTest}.
 */
class AdapterPackageScanTest {

    @Test
    @DisplayName("a @Component in the adapter package of a test source set is not a bean of the application")
    void strayComponentInAdapterPackageIsNoBean() {
        Startup startup = RoleStartup.start(RoleProperties.web());
        ConfigurableApplicationContext context = startup.context();
        try {
            assertThat(startup.failure()).as("start-up of the web role").isNull();
            assertThat(context.getBeanNamesForType(StrayAdapterComponent.class))
                    .as("beans of type StrayAdapterComponent in the web role")
                    .isEmpty();
        } finally {
            if (context != null) {
                context.close();
            }
        }
    }
}
