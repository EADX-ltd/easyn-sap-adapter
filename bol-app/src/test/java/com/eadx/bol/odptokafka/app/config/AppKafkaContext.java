package com.eadx.bol.odptokafka.app.config;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.autoconfigure.kafka.KafkaAutoConfiguration;
import org.springframework.boot.context.annotation.Configurations;
import org.springframework.boot.test.context.ConfigDataApplicationContextInitializer;
import org.springframework.boot.test.util.TestPropertyValues;
import org.springframework.context.ApplicationContext;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;

import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;

/**
 * The Kafka slice of the application context over the shipped property files: Boot's Kafka auto-configuration, with the
 * configuration loaded as the app loads it ({@code application.properties} importing {@code common.properties},
 * {@code generated.properties} and {@code runtime.properties}). No broker is contacted; only beans are created.
 */
public final class AppKafkaContext {

    private static final Logger LOG = LoggerFactory.getLogger(AppKafkaContext.class);

    private static final AtomicInteger BOOTS = new AtomicInteger();

    /** The started slice context, shared by every read in this JVM; {@code null} until the first read. */
    private static ConfigurableApplicationContext context;

    private AppKafkaContext() {
    }

    /**
     * The number of slice context boots in this JVM so far.
     *
     * @return the boot count
     */
    static int boots() {
        return BOOTS.get();
    }

    /**
     * Runs a function against the started slice context and returns its result. The context is started on the first
     * call and shared by every later call in this JVM, so the function must only read from it.
     *
     * @param read what to read from the context; must not change it
     * @param <T>  the type read
     * @return the function's result
     */
    public static <T> T inContext(Function<ApplicationContext, T> read) {
        return read.apply(context());
    }

    private static synchronized ConfigurableApplicationContext context() {
        if (context == null) {
            context = boot();
        }
        return context;
    }

    private static ConfigurableApplicationContext boot() {
        LOG.info("AppKafkaContext boots the Kafka slice context (boot {})", BOOTS.incrementAndGet());
        AnnotationConfigApplicationContext ctx = new AnnotationConfigApplicationContext();
        ctx.setAllowBeanDefinitionOverriding(false);
        ctx.setAllowCircularReferences(false);
        // the shipped files leave the Kafka addresses empty; a closed local port stands in for what each
        // deployment sets
        TestPropertyValues.of(
                "spring.kafka.bootstrap-servers=localhost:1",
                "spring.kafka.properties.schema.registry.url=http://localhost:1").applyTo(ctx);
        ctx.register(Configurations.getClasses(AutoConfigurations.of(KafkaAutoConfiguration.class)));
        new ConfigDataApplicationContextInitializer().initialize(ctx);
        try {
            ctx.refresh();
        } catch (RuntimeException e) {
            ctx.close();
            throw new IllegalStateException("Kafka slice context failed to start", e);
        }
        ctx.registerShutdownHook();
        return ctx;
    }
}
