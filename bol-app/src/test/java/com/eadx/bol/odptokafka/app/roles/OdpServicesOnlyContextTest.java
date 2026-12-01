package com.eadx.bol.odptokafka.app.roles;

import com.eadx.bol.odptokafka.adapter.odp.OdpDataProvider;
import com.eadx.bol.odptokafka.adapter.tasks.base.DeltaSchedulerTasks;
import com.eadx.bol.odptokafka.app.SapPlaceholders;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.boot.test.mock.mockito.MockBean;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.TestPropertySource;

import static org.assertj.core.api.Assertions.assertThat;

/** Only {@code odp.services.enabled}: the table services start, the delta scheduler does not (bol/README.md). */
@ActiveProfiles("web")
@SapPlaceholders.Applied
@TestPropertySource(properties = {
        RoleProperties.S4_SCHEDULER_OFF,
        RoleProperties.SCHEDULERS_OFF,
        RoleProperties.ODP_SERVICES_ON,
        RoleProperties.MONITORING_OFF
})
class OdpServicesOnlyContextTest extends RoleContextTest {

    /** SAP boundary: the real provider opens the JCo destination at start-up (OdpCoordinator). */
    @MockBean
    private OdpDataProvider odpDataProvider;

    @Test
    @DisplayName("with only the ODP services role the application starts and holds no delta scheduler")
    void startsWithoutDeltaScheduler() {
        assertThat(context.getBeanProvider(DeltaSchedulerTasks.class).getIfAvailable())
                .as("DeltaSchedulerTasks bean with only odp.services.enabled and s4.scheduler.enabled off")
                .isNull();
    }
}
