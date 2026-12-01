package com.eadx.bol.odptokafka.app.config;

import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.scheduling.annotation.EnableScheduling;
import org.springframework.scheduling.annotation.SchedulingConfigurer;
import org.springframework.scheduling.concurrent.ThreadPoolTaskScheduler;
import org.springframework.scheduling.config.ScheduledTaskRegistrar;

@Configuration
@EnableScheduling
@EnableConfigurationProperties(DeltaSchedulerProperties.class)
class SchedulingConfiguration implements SchedulingConfigurer {

    private final Integer schedulerPoolSize;

    /**
     * Takes the size of the scheduler's thread pool from the settings.
     *
     * @param properties the {@code delta.scheduler.*} settings
     */
    public SchedulingConfiguration(DeltaSchedulerProperties properties) {
        this.schedulerPoolSize = properties.pool().size();
    }

    /**
     * The scheduler of every {@code @Scheduled} method. As a bean its lifecycle is Spring's: on shutdown it
     * stops taking tasks and waits up to 30 s for running ones before the context closes further.
     */
    @Bean
    public ThreadPoolTaskScheduler taskScheduler() {
        ThreadPoolTaskScheduler threadPoolTaskScheduler = new ThreadPoolTaskScheduler();

        threadPoolTaskScheduler.setPoolSize(schedulerPoolSize);
        threadPoolTaskScheduler.setThreadNamePrefix("delta-scheduled-task-pool-");
        threadPoolTaskScheduler.setWaitForTasksToCompleteOnShutdown(true);
        threadPoolTaskScheduler.setAwaitTerminationSeconds(30);

        return threadPoolTaskScheduler;
    }

    @Override
    public void configureTasks(ScheduledTaskRegistrar taskRegistrar) {
        taskRegistrar.setTaskScheduler(taskScheduler());
    }

}
