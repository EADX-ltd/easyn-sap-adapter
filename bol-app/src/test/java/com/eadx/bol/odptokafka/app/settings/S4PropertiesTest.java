package com.eadx.bol.odptokafka.app.settings;

import static org.assertj.core.api.Assertions.assertThat;

import com.eadx.bol.odptokafka.adapter.tasks.slot.S4Properties;
import com.eadx.bol.odptokafka.adapter.tasks.slot.S4Properties.Scheduler;
import com.eadx.bol.odptokafka.adapter.tasks.slot.S4Properties.Statistics;
import com.eadx.bol.odptokafka.adapter.tasks.slot.S4Properties.TaskList;
import com.eadx.bol.odptokafka.adapter.tasks.slot.S4Properties.Tables;
import com.eadx.bol.odptokafka.adapter.tasks.slot.S4Properties.Task;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.boot.context.properties.EnableConfigurationProperties;

/**
 * {@link S4Properties} binds {@code s4.scheduler.enabled}, {@code s4.task.list.*} and
 * {@code s4.statistics.tables.exclude}, from the defaults of {@code runtime.properties} and from the environment names
 * of the README settings table; the excluded tables split as the former {@code .split(',')} expression did.
 */
class S4PropertiesTest {

    @Test
    @DisplayName("binds the defaults of runtime.properties")
    void bindsTheDefaults() {
        SettingsRunner.withFiles()
                .withUserConfiguration(Config.class)
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    S4Properties properties = context.getBean(S4Properties.class);
                    // README rows: s4.scheduler.enabled false; s4.task.list.week-day, every-day and
                    // s4.statistics.tables.exclude empty
                    assertThat(properties).isEqualTo(new S4Properties(new Scheduler("false"),
                            new Task(new TaskList("", "")), new Statistics(new Tables(""))));
                    // "".split(",") gives one empty element, as the former SpEL expression did
                    assertThat(properties.statistics().tables().excludedTables()).containsExactly("");
                });
    }

    @Test
    @DisplayName("binds the README env names, the legacy name of the excluded tables included")
    void bindsTheReadmeEnvNames() {
        SettingsRunner.withEnv(Map.of(
                        "S4_SCHEDULER_ENABLED", "true",
                        "S4_TASK_LIST_WEEKDAY", "MARA,1,delta",
                        "S4_TASK_LIST_EVERYDAY", "KNA1,2,full",
                        "STATISTICS_TABLES_EXCLUDE", "ACDOCA,MARC"))
                .withUserConfiguration(Config.class)
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    S4Properties properties = context.getBean(S4Properties.class);
                    assertThat(properties).isEqualTo(new S4Properties(new Scheduler("true"),
                            new Task(new TaskList("MARA,1,delta", "KNA1,2,full")),
                            new Statistics(new Tables("ACDOCA,MARC"))));
                    assertThat(properties.statistics().tables().excludedTables())
                            .isEqualTo(List.of("ACDOCA", "MARC"));
                });
    }

    @Test
    @DisplayName("binds the README Boot name of the excluded tables")
    void bindsTheBootNameOfTheExcludedTables() {
        SettingsRunner.withEnv(Map.of("S4_STATISTICS_TABLES_EXCLUDE", "BKPF"))
                .withUserConfiguration(Config.class)
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    assertThat(context.getBean(S4Properties.class).statistics().tables().exclude()).isEqualTo("BKPF");
                });
    }

    @EnableConfigurationProperties(S4Properties.class)
    static class Config {
    }
}
