package com.eadx.bol.odptokafka.app.settings;

import static org.assertj.core.api.Assertions.assertThat;

import com.eadx.bol.odptokafka.adapter.tasks.slot.ApplicationSchedulerS4Properties;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;

/**
 * {@link ApplicationSchedulerS4Properties} binds {@code application.scheduler.s4.full-load-view-list}, from the default
 * of {@code runtime.properties} and from both environment names of the README settings table, as a list; an absent
 * key gives an empty list.
 */
class ApplicationSchedulerS4PropertiesTest {

    @Test
    @DisplayName("binds the default of runtime.properties")
    void bindsTheDefault() {
        SettingsRunner.withFiles()
                .withUserConfiguration(Config.class)
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    ApplicationSchedulerS4Properties properties = context.getBean(ApplicationSchedulerS4Properties.class);
                    // README row: application.scheduler.s4.full-load-view-list empty
                    assertThat(properties).isEqualTo(new ApplicationSchedulerS4Properties(List.of()));
                    assertThat(properties.fullLoadViews()).isEmpty();
                });
    }

    @Test
    @DisplayName("binds the README legacy env name")
    void bindsTheLegacyEnvName() {
        SettingsRunner.withEnv(Map.of("S4_FULL_LOAD_VIEW_LIST", "ACDOCA,MARA"))
                .withUserConfiguration(Config.class)
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    ApplicationSchedulerS4Properties properties = context.getBean(ApplicationSchedulerS4Properties.class);
                    assertThat(properties).isEqualTo(new ApplicationSchedulerS4Properties(List.of("ACDOCA", "MARA")));
                    assertThat(properties.fullLoadViews()).isEqualTo(List.of("ACDOCA", "MARA"));
                });
    }

    @Test
    @DisplayName("binds the README Boot env name")
    void bindsTheBootEnvName() {
        SettingsRunner.withEnv(Map.of("APPLICATION_SCHEDULER_S4_FULLLOADVIEWLIST", "BKPF"))
                .withUserConfiguration(Config.class)
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    assertThat(context.getBean(ApplicationSchedulerS4Properties.class))
                            .isEqualTo(new ApplicationSchedulerS4Properties(List.of("BKPF")));
                });
    }

    @Test
    @DisplayName("an absent application.scheduler.s4.full-load-view-list gives no full-load views")
    void anAbsentKeyGivesNoFullLoadViews() {
        new ApplicationContextRunner()
                .withUserConfiguration(Config.class)
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    // README row: empty, no table is loaded in full only
                    assertThat(context.getBean(ApplicationSchedulerS4Properties.class).fullLoadViews()).isEmpty();
                });
    }

    @EnableConfigurationProperties(ApplicationSchedulerS4Properties.class)
    static class Config {
    }
}
