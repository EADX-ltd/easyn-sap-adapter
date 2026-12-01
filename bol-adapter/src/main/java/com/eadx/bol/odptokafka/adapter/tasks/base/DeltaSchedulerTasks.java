package com.eadx.bol.odptokafka.adapter.tasks.base;

import com.eadx.bol.odptokafka.adapter.enums.SourceSystem;
import com.eadx.bol.odptokafka.adapter.service.base.OdpService;
import com.eadx.bol.odptokafka.adapter.table.TableCatalog;
import com.eadx.bol.odptokafka.adapter.table.TableDefinition;
import com.eadx.bol.odptokafka.adapter.tasks.SchedulersProperties;
import com.eadx.bol.odptokafka.adapter.tasks.slot.ApplicationSchedulerS4Properties;
import jakarta.annotation.PostConstruct;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.scheduling.annotation.SchedulingConfigurer;
import org.springframework.scheduling.config.FixedDelayTask;
import org.springframework.scheduling.config.ScheduledTaskRegistrar;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

/**
 * The delta scheduler of every S/4 table of the {@link TableCatalog}: one {@link BaseSchedulerTask} per S/4 table with
 * an ODP service, each registered with Spring's scheduler as its own fixed-delay task, first 60 seconds after start-up,
 * then {@code delta.scheduler.delay.seconds} seconds after the previous tick of that table ended. A bean only when
 * {@code s4.scheduler.enabled} is true. Each tick checks {@code schedulers.enabled} and the full-load view list
 * ({@code application.scheduler.s4.full-load-view-list}) in {@link BaseSchedulerTask}.
 */
@Component
@ConditionalOnProperty(name = "s4.scheduler.enabled", havingValue = "true")
@EnableConfigurationProperties({SchedulersProperties.class, ApplicationSchedulerS4Properties.class})
public class DeltaSchedulerTasks implements SchedulingConfigurer {

    private static final Duration INITIAL_DELAY = Duration.ofSeconds(60);

    private final Map<String, BaseSchedulerTask<String, ?, ?>> tasks;

    private final Duration delay;

    /**
     * Builds one delta task per S/4 table of the catalog that has an ODP service; a table of another source system, or
     * one without a service, gets none.
     *
     * @param catalog      the tables of the role
     * @param schedulers   {@code schedulers.enabled}: false makes every tick a no-op
     * @param schedulerS4  the full-load view list: the tick of a table in it loads nothing
     * @param delaySeconds {@code delta.scheduler.delay.seconds}: the seconds between the end of one tick of a table
     *                     and the start of its next
     */
    public DeltaSchedulerTasks(TableCatalog catalog, SchedulersProperties schedulers,
                               ApplicationSchedulerS4Properties schedulerS4,
                               @Value("${delta.scheduler.delay.seconds}") long delaySeconds) {
        Map<String, BaseSchedulerTask<String, ?, ?>> byName = new LinkedHashMap<>();
        for (TableDefinition definition : catalog.all()) {
            if (definition.getSourceSystem() != SourceSystem.S4) {
                continue;
            }
            String name = TableCatalog.normalise(definition.getTableName());
            catalog.service(name).ifPresent(service ->
                    byName.put(name, newTask(service, schedulers.enabled(), schedulerS4.fullLoadViews())));
        }
        this.tasks = Collections.unmodifiableMap(byName);
        this.delay = Duration.ofSeconds(delaySeconds);
    }

    private static <D, A> BaseSchedulerTask<String, A, D> newTask(OdpService<String, D, A> service, boolean enabled,
                                                                  List<String> fullLoadViews) {
        return new BaseSchedulerTask<String, A, D>(service, enabled, fullLoadViews) {
        };
    }

    /**
     * Logs the start of each table's delta task, one line per table.
     */
    @PostConstruct
    public void init() {
        tasks.values().forEach(BaseSchedulerTask::init);
    }

    /**
     * Registers one fixed-delay task per S/4 table, its runnable the table's {@link BaseSchedulerTask#getDelta()}.
     *
     * @param registrar the registrar of Spring's scheduler
     */
    @Override
    public void configureTasks(ScheduledTaskRegistrar registrar) {
        tasks.values().forEach(task -> registrar.addFixedDelayTask(new FixedDelayTask(task::getDelta, delay,
                INITIAL_DELAY)));
    }

    /**
     * The delta task of one table.
     *
     * @param tableName the table name in any spelling {@link TableCatalog#normalise(String)} accepts, may be
     *                  {@code null}
     * @return the table's task, empty when the name is no S/4 table with an ODP service in this role
     */
    public Optional<BaseSchedulerTask<?, ?, ?>> task(String tableName) {
        return Optional.ofNullable(tasks.get(TableCatalog.normalise(tableName)));
    }
}
