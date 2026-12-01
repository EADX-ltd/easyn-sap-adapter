package com.eadx.bol.odptokafka.adapter.tasks.base;

import com.eadx.bol.odptokafka.adapter.enums.SourceSystem;
import com.eadx.bol.odptokafka.adapter.kafka.producer.base.BaseKafkaProducer;
import com.eadx.bol.odptokafka.adapter.kafka.producer.base.KafkaProducer;
import com.eadx.bol.odptokafka.adapter.mapper.base.IdentityAvroDtoMapper;
import com.eadx.bol.odptokafka.adapter.odp.TableType;
import com.eadx.bol.odptokafka.adapter.service.base.FakeOdpService;
import com.eadx.bol.odptokafka.adapter.service.base.OdpService;
import com.eadx.bol.odptokafka.adapter.service.base.OdpService.ExtractionMode;
import com.eadx.bol.odptokafka.adapter.table.TableCatalog;
import com.eadx.bol.odptokafka.adapter.table.TableDefinition;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.autoconfigure.context.PropertyPlaceholderAutoConfiguration;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.ApplicationContext;
import org.springframework.scheduling.config.FixedDelayTask;
import org.springframework.scheduling.config.ScheduledTaskRegistrar;

import java.time.Duration;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The generic delta scheduler in a Spring context with the real {@link TableCatalog}, strict placeholder resolution as
 * in the application ({@link PropertyPlaceholderAutoConfiguration}) and the system boundary replaced: three
 * {@link FakeOdpService}s stand for SAP and three producers that are never asked to send stand for Kafka, each producer
 * carrying the definition of its table: {@code FIRST_S4} and {@code SECOND_S4} of {@link SourceSystem#S4},
 * {@code THIRD_CSV} of {@link SourceSystem#CSV}. A tick goes through the interface Spring uses: the scheduler
 * configures a {@link ScheduledTaskRegistrar} and the test runs each registered fixed-delay runnable once, by hand.
 * Expected values come from the two S/4 tables of this fixture and the two tick settings
 * ({@code schedulers.enabled}, {@code application.scheduler.s4.full-load-view-list}).
 */
class DeltaSchedulerTasksTest {

    private static final String FIRST = "FIRST_S4";
    private static final String SECOND = "SECOND_S4";
    private static final String THIRD = "THIRD_CSV";

    private final FakeOdpService<String, Object, Object> first = FakeOdpService.named(FIRST);
    private final FakeOdpService<String, Object, Object> second = FakeOdpService.named(SECOND);
    private final FakeOdpService<String, Object, Object> third = FakeOdpService.named(THIRD);

    private ApplicationContextRunner runner() {
        return new ApplicationContextRunner()
                .withConfiguration(AutoConfigurations.of(PropertyPlaceholderAutoConfiguration.class))
                .withBean("firstService", OdpService.class, () -> first)
                .withBean("secondService", OdpService.class, () -> second)
                .withBean("thirdService", OdpService.class, () -> third)
                .withBean("firstProducer", KafkaProducer.class, () -> producer(FIRST, SourceSystem.S4))
                .withBean("secondProducer", KafkaProducer.class, () -> producer(SECOND, SourceSystem.S4))
                .withBean("thirdProducer", KafkaProducer.class, () -> producer(THIRD, SourceSystem.CSV))
                .withBean(TableCatalog.class)
                .withBean(DeltaSchedulerTasks.class)
                .withPropertyValues("s4.scheduler.enabled=true", "delta.scheduler.delay.seconds=30");
    }

    @Test
    @DisplayName("both S/4 tables of the catalog are ticked, each by its own task")
    void bothS4TablesAreTickedEachByItsOwnTask() {
        runner().withPropertyValues("schedulers.enabled=true").run(context -> {
            List<FixedDelayTask> tasks = tick(context);

            assertThat(tasks).as("fixed-delay tasks registered for the S/4 tables").hasSize(2);
            assertThat(first.tryLoads()).as("loads of " + FIRST + " with schedulers.enabled")
                    .isEqualTo(List.of(ExtractionMode.D));
            assertThat(second.tryLoads()).as("loads of " + SECOND + " with schedulers.enabled")
                    .isEqualTo(List.of(ExtractionMode.D));
        });
    }

    @Test
    @DisplayName("a CSV table of the catalog gets no delta task")
    void csvTableGetsNoDeltaTask() {
        runner().withPropertyValues("schedulers.enabled=true").run(context -> {
            tick(context);

            assertThat(third.tryLoads()).as("loads of " + THIRD + " with schedulers.enabled").isEmpty();
            assertThat(context.getBean(DeltaSchedulerTasks.class).task(THIRD)).as("task of " + THIRD).isEmpty();
        });
    }

    @Test
    @DisplayName("with schedulers.enabled=false no table is loaded")
    void disabledSchedulersLoadNothing() {
        runner().withPropertyValues("schedulers.enabled=false").run(context -> {
            tick(context);

            assertThat(first.tryLoads()).as("loads of " + FIRST + " with schedulers.enabled=false").isEmpty();
            assertThat(second.tryLoads()).as("loads of " + SECOND + " with schedulers.enabled=false").isEmpty();
        });
    }

    @Test
    @DisplayName("a table of the full-load view list is skipped")
    void tableOfTheFullLoadListIsSkipped() {
        runner().withPropertyValues("schedulers.enabled=true",
                "application.scheduler.s4.full-load-view-list=" + FIRST).run(context -> {
            tick(context);

            assertThat(first.tryLoads())
                    .as("loads of " + FIRST + " when application.scheduler.s4.full-load-view-list names it")
                    .isEmpty();
            assertThat(second.tryLoads())
                    .as("loads of " + SECOND + " when application.scheduler.s4.full-load-view-list names another table")
                    .isEqualTo(List.of(ExtractionMode.D));
        });
    }

    @Test
    @DisplayName("without schedulers.enabled and the full-load list the scheduler starts and loads nothing")
    void startsWithDefaultsAndLoadsNothing() {
        runner().run(context -> {
            assertThat(context)
                    .as("context without schedulers.enabled and application.scheduler.s4.full-load-view-list")
                    .hasNotFailed();

            tick(context);

            assertThat(first.tryLoads()).as("loads of " + FIRST + " without schedulers.enabled").isEmpty();
            assertThat(second.tryLoads()).as("loads of " + SECOND + " without schedulers.enabled").isEmpty();
        });
    }

    @Test
    @DisplayName("a full-load view list naming another table leaves both S/4 tables loaded")
    void fullLoadListOfAnotherTableLeavesBothLoaded() {
        runner().withPropertyValues("schedulers.enabled=true",
                "application.scheduler.s4.full-load-view-list=OTHER").run(context -> {
            tick(context);

            assertThat(first.tryLoads())
                    .as("loads of " + FIRST + " when application.scheduler.s4.full-load-view-list names another table")
                    .isEqualTo(List.of(ExtractionMode.D));
            assertThat(second.tryLoads())
                    .as("loads of " + SECOND + " when application.scheduler.s4.full-load-view-list names another table")
                    .isEqualTo(List.of(ExtractionMode.D));
        });
    }

    @Test
    @DisplayName("each task is registered with a 60 second initial delay and the configured fixed delay")
    void eachTaskHasTheInitialAndFixedDelay() {
        runner().withPropertyValues("schedulers.enabled=true").run(context -> {
            ScheduledTaskRegistrar registrar = new ScheduledTaskRegistrar();
            context.getBean(DeltaSchedulerTasks.class).configureTasks(registrar);

            assertThat(registrar.getFixedDelayTaskList()).as("fixed-delay tasks registered").hasSize(2)
                    .allSatisfy(task -> {
                        assertThat(task.getInitialDelayDuration()).as("initial delay of a delta task")
                                .isEqualTo(Duration.ofSeconds(60));
                        assertThat(task.getIntervalDuration())
                                .as("fixed delay of a delta task from delta.scheduler.delay.seconds")
                                .isEqualTo(Duration.ofSeconds(30));
                    });
        });
    }

    @Test
    @DisplayName("with s4.scheduler.enabled=false the scheduler is not a bean")
    void notABeanWhenS4SchedulerDisabled() {
        runner().withPropertyValues("s4.scheduler.enabled=false").run(context ->
                assertThat(context).as("context with s4.scheduler.enabled=false")
                        .hasNotFailed()
                        .doesNotHaveBean(DeltaSchedulerTasks.class));
    }

    @Test
    @DisplayName("task(name) finds one table by the catalog's name rule")
    void taskFindsOneTableByTheCatalogsNameRule() {
        runner().withPropertyValues("schedulers.enabled=true").run(context -> {
            DeltaSchedulerTasks scheduler = context.getBean(DeltaSchedulerTasks.class);

            assertThat(scheduler.task(" first_s4 ")).as("task of ' first_s4 '").isPresent();
            scheduler.task(" first_s4 ").orElseThrow().getDelta();
            assertThat(first.tryLoads()).as("loads of " + FIRST + " after a tick of its task")
                    .isEqualTo(List.of(ExtractionMode.D));
            assertThat(second.tryLoads()).as("loads of " + SECOND + " after a tick of the task of " + FIRST)
                    .isEmpty();
            assertThat(scheduler.task("NONE")).as("task of NONE").isEmpty();
        });
    }

    private static List<FixedDelayTask> tick(ApplicationContext context) {
        ScheduledTaskRegistrar registrar = new ScheduledTaskRegistrar();
        context.getBean(DeltaSchedulerTasks.class).configureTasks(registrar);
        List<FixedDelayTask> tasks = registrar.getFixedDelayTaskList().stream()
                .map(FixedDelayTask.class::cast)
                .toList();
        tasks.forEach(task -> task.getRunnable().run());
        return tasks;
    }

    private static KafkaProducer<String, Object, Object> producer(String table, SourceSystem sourceSystem) {
        return new BaseKafkaProducer<String, Object, Object>(null, avro -> null, new IdentityAvroDtoMapper<>(),
                Object.class, Object.class, null, new Definition(table, sourceSystem)) {
        };
    }

    /**
     * A test-only table definition: the table name and source system as given, the table name as view and topic,
     * {@link Object} for both class types.
     */
    private record Definition(String tableName, SourceSystem sourceSystem) implements TableDefinition {

        @Override
        public String getTableName() {
            return tableName;
        }

        @Override
        public String getTopicName() {
            return tableName;
        }

        @Override
        public String getViewName() {
            return tableName;
        }

        @Override
        public Class<?> getClassType() {
            return Object.class;
        }

        @Override
        public Class<?> getAvroClassType() {
            return Object.class;
        }

        @Override
        public SourceSystem getSourceSystem() {
            return sourceSystem;
        }

        @Override
        public TableType getTableType() {
            return TableType.TRANSACTIONAL;
        }
    }
}
