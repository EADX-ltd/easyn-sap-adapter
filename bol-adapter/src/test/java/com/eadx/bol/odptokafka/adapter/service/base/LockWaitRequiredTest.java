package com.eadx.bol.odptokafka.adapter.service.base;

import com.eadx.bol.odptokafka.adapter.service.base.OdpService.ExtractionMode;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Pins that the table-lock wait has no default in code: a service built outside Spring whose
 * {@code odp.load.lock-wait} was never bound refuses a load, and the refusal names the key.
 */
class LockWaitRequiredTest {

    @Test
    @DisplayName("a load of a service whose odp.load.lock-wait was never bound is refused naming the key")
    void unboundLockWait_shouldRefuseLoadNamingKey() {
        PackageSizeSettingTest.TestOdpService service = new PackageSizeSettingTest.TestOdpService();

        assertThatThrownBy(() -> service.loadBatches(ExtractionMode.F, 1L))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("Property odp.load.lock-wait is not set");
    }
}
