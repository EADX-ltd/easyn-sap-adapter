package com.eadx.bol.odptokafka.app.roles;

import com.eadx.bol.odptokafka.adapter.odp.OdpConnector;
import com.eadx.bol.odptokafka.adapter.tasks.slot.SlotScheduledTask;
import com.eadx.bol.odptokafka.adapter.odp.OdpDataProvider;
import com.eadx.bol.odptokafka.app.replay.NativeJcoLibrary;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.springframework.boot.test.mock.mockito.MockBean;
import org.springframework.test.context.TestPropertySource;

import com.eadx.bol.odptokafka.app.SapPlaceholders;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The s4 role's flag set (bol/README.md).
 */
@SapPlaceholders.Applied
@TestPropertySource(properties = {
        RoleProperties.S4_SCHEDULER_ON,
        RoleProperties.SCHEDULERS_ON,
        RoleProperties.ODP_SERVICES_ON,
        RoleProperties.MONITORING_ON
})
@ExtendWith(NativeJcoLibrary.class)
class S4RoleContextTest extends RoleContextTest {

    /** SAP boundary: the real provider opens the JCo destination at start-up (OdpCoordinator). */
    @MockBean
    private OdpDataProvider odpDataProvider;

    /** SAP record-count port: the table services' real {@code getSapRecordCount()} asks it. */
    @MockBean
    private OdpConnector odpConnector;

    @Test
    @DisplayName("L5-12 the s4 role has the slot scheduler")
    void s4Role() {
        assertThat(beansOf(SlotScheduledTask.class)).isEqualTo(1);
    }

    @Test
    @DisplayName("the slot task lists default to empty, not to a pair of quotes")
    void slotListsDefaultToEmpty() {
        assertThat(context.getEnvironment().getProperty("s4.task.list.week-day"))
                .as("s4.task.list.week-day").isEmpty();
        assertThat(context.getEnvironment().getProperty("s4.task.list.every-day"))
                .as("s4.task.list.every-day").isEmpty();
    }
}
