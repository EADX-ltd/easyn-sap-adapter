package com.eadx.bol.odptokafka.app.config;

import static org.assertj.core.api.Assertions.assertThat;

import com.eadx.bol.odptokafka.app.settings.SettingsRunner;
import java.util.Map;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.scheduling.concurrent.ThreadPoolTaskScheduler;

/**
 * {@link DeltaSchedulerProperties} binds {@code delta.scheduler.pool.size} into the task scheduler of
 * {@link SchedulingConfiguration}, from the default of {@code runtime.properties} and from the environment names of
 * the README settings table.
 */
class DeltaSchedulerPropertiesTest {

    @Test
    @DisplayName("binds the defaults of runtime.properties")
    void bindsTheDefaults() {
        SettingsRunner.withFiles()
                .withUserConfiguration(SchedulingConfiguration.class)
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    // README table row of delta.scheduler.pool.size: default 12
                    assertThat(context.getBean(DeltaSchedulerProperties.class))
                            .isEqualTo(new DeltaSchedulerProperties(new DeltaSchedulerProperties.Pool(12)));
                    assertThat(corePoolSize(context.getBean(ThreadPoolTaskScheduler.class))).isEqualTo(12);
                });
    }

    @ParameterizedTest(name = "binds the README env name {0}")
    @ValueSource(strings = {"DELTA_SCHEDULER_POOL_SIZE", "SCHEDULER_POOL_SIZE"})
    @DisplayName("binds the README env names")
    void bindsTheReadmeEnvNames(String poolSizeName) {
        SettingsRunner.withEnv(Map.of(poolSizeName, "3"))
                .withUserConfiguration(SchedulingConfiguration.class)
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    assertThat(context.getBean(DeltaSchedulerProperties.class))
                            .isEqualTo(new DeltaSchedulerProperties(new DeltaSchedulerProperties.Pool(3)));
                    assertThat(corePoolSize(context.getBean(ThreadPoolTaskScheduler.class))).isEqualTo(3);
                });
    }

    /** The configured size of an initialized scheduler is its core size; its pool size counts live threads. */
    private static int corePoolSize(ThreadPoolTaskScheduler scheduler) {
        return scheduler.getScheduledThreadPoolExecutor().getCorePoolSize();
    }
}
