package com.eadx.bol.odptokafka.app.config;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.scheduling.concurrent.ThreadPoolTaskScheduler;
import org.springframework.test.util.ReflectionTestUtils;

import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Tests that {@code SchedulingConfiguration} supplies one {@code ThreadPoolTaskScheduler} of the configured pool size
 * that waits for its tasks on shutdown, and that {@code @Scheduled} methods run on its threads. An
 * {@code ApplicationContextRunner} with a recording scheduled task.
 */
class SchedulingConfigurationTest {

    private static final String THREAD_NAME_PREFIX = "delta-scheduled-task-pool-";

    private final ApplicationContextRunner contextRunner = new ApplicationContextRunner()
            .withUserConfiguration(SchedulingConfiguration.class)
            .withPropertyValues("delta.scheduler.pool.size=2");

    @Test
    @DisplayName("the task scheduler is a bean that waits for its tasks on shutdown")
    void taskSchedulerIsABeanThatWaitsForItsTasksOnShutdown() {
        contextRunner.run(context -> {
            Map<String, ThreadPoolTaskScheduler> schedulers = context.getBeansOfType(ThreadPoolTaskScheduler.class);
            assertEquals(1, schedulers.size(), "ThreadPoolTaskScheduler beans");

            ThreadPoolTaskScheduler scheduler = schedulers.values().iterator().next();
            // getPoolSize() of an initialized scheduler counts live threads; the configured size is the core size
            assertEquals(2, scheduler.getScheduledThreadPoolExecutor().getCorePoolSize(), "configured pool size");
            assertEquals(THREAD_NAME_PREFIX, scheduler.getThreadNamePrefix(), "thread name prefix");
            assertEquals(true, ReflectionTestUtils.getField(scheduler, "waitForTasksToCompleteOnShutdown"),
                    "waitForTasksToCompleteOnShutdown");
            assertEquals(30000L, ReflectionTestUtils.getField(scheduler, "awaitTerminationMillis"),
                    "awaitTerminationMillis");
        });
    }

    @Test
    @DisplayName("scheduled methods run on the scheduler bean")
    void scheduledMethodsRunOnTheSchedulerBean() {
        contextRunner.withUserConfiguration(RecordingTaskConfiguration.class).run(context -> {
            RecordingTask task = context.getBean(RecordingTask.class);
            assertTrue(task.ran.await(5, TimeUnit.SECONDS), "scheduled method ran within 5 s");
            String threadName = task.threadName.get();
            assertNotNull(threadName, "thread name of the scheduled method");
            assertTrue(threadName.startsWith(THREAD_NAME_PREFIX),
                    "thread name of the scheduled method starts with " + THREAD_NAME_PREFIX + ": " + threadName);
        });
    }

    @Configuration
    static class RecordingTaskConfiguration {

        @Bean
        RecordingTask recordingTask() {
            return new RecordingTask();
        }
    }

    static class RecordingTask {

        final CountDownLatch ran = new CountDownLatch(1);
        final AtomicReference<String> threadName = new AtomicReference<>();

        @Scheduled(fixedDelay = 10)
        void record() {
            threadName.compareAndSet(null, Thread.currentThread().getName());
            ran.countDown();
        }
    }
}
