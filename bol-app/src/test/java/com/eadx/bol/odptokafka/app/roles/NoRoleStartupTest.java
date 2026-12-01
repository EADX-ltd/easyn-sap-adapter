package com.eadx.bol.odptokafka.app.roles;

import com.eadx.bol.odptokafka.adapter.odp.OdpDataProvider;
import com.eadx.bol.odptokafka.adapter.tasks.base.BaseSchedulerTask;
import com.eadx.bol.odptokafka.adapter.tasks.slot.S4SlotTaskFactory;
import com.eadx.bol.odptokafka.adapter.tasks.slot.SlotScheduledTask;
import com.eadx.bol.odptokafka.app.OdpToKafkaApplication;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;
import org.springframework.beans.factory.config.BeanFactoryPostProcessor;
import org.springframework.beans.factory.config.ConfigurableListableBeanFactory;
import org.springframework.beans.factory.support.BeanDefinitionRegistry;
import org.springframework.boot.Banner;
import org.springframework.boot.WebApplicationType;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.boot.context.TypeExcludeFilter;
import org.springframework.context.ApplicationContextInitializer;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.core.NestedExceptionUtils;
import org.springframework.core.type.classreading.MetadataReader;
import org.springframework.core.type.classreading.MetadataReaderFactory;
import org.springframework.test.context.TestPropertySource;

import java.io.IOException;
import java.util.Arrays;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;

/**
 * Starts the whole application as deployed, with no role variable set, and expects start-up to fail
 * (bol/README.md "Roles").
 * <p>
 * Not a {@code @SpringBootTest}: the context under test must fail to start, which a cached test context cannot
 * show. The boundaries are those of {@link RoleContextTest}: its property list is passed as command-line
 * arguments (so it outranks runtime.properties), the SAP provider is replaced by a
 * Mockito mock the way {@code @MockBean} does it, and test-only configuration classes are kept out of the
 * component scan the way {@code @SpringBootTest} does it.
 */
class NoRoleStartupTest {

    @Test
    @DisplayName("an instance started without a role creates no S/4 scheduler and fails start-up naming the role variables")
    void noRoleFailsStartup() throws Exception {
        String[] args = Stream.concat(
                        Arrays.stream(RoleContextTest.class.getAnnotation(TestPropertySource.class).properties()),
                        Stream.of("server.port=0"))
                .map(property -> "--" + property)
                .toArray(String[]::new);
        SpringApplicationBuilder builder = new SpringApplicationBuilder(OdpToKafkaApplication.class)
                .web(WebApplicationType.SERVLET)
                .bannerMode(Banner.Mode.OFF)
                .registerShutdownHook(false)
                .initializers(new BoundaryInitializer());
        AtomicReference<ConfigurableApplicationContext> started = new AtomicReference<>();

        Throwable failure = catchThrowable(() -> started.set(builder.run(args)));

        try (ConfigurableApplicationContext context = started.get()) {
            if (context != null) {
                assertThat(context.getBeanNamesForType(SlotScheduledTask.class).length
                        + context.getBeanNamesForType(S4SlotTaskFactory.class).length
                        + context.getBeanNamesForType(BaseSchedulerTask.class).length)
                        .as("S/4 slot and delta scheduler beans of an instance without a role")
                        .isZero();
            }
        }
        assertThat(failure).as("start-up of an instance without a role").isNotNull();
        assertThat(NestedExceptionUtils.getMostSpecificCause(failure))
                .hasMessageContainingAll("S4_SCHEDULER_ENABLED", "SCHEDULERS_ENABLED", "ODP_SERVICES_ENABLED");
    }

    /** Installs the test boundaries before the context refreshes. */
    static final class BoundaryInitializer implements ApplicationContextInitializer<ConfigurableApplicationContext> {

        @Override
        public void initialize(ConfigurableApplicationContext context) {
            context.getBeanFactory().registerSingleton(TestClassesExcludeFilter.class.getName(), new TestClassesExcludeFilter());
            context.addBeanFactoryPostProcessor(new BoundaryMocks());
        }
    }

    /**
     * SAP boundary. A programmatic post-processor runs after the component scan and before the post-processors
     * registered as beans, so the real bean is replaced before any of them is created.
     */
    private static final class BoundaryMocks implements BeanFactoryPostProcessor {

        @Override
        public void postProcessBeanFactory(ConfigurableListableBeanFactory beanFactory) {
            BeanDefinitionRegistry registry = (BeanDefinitionRegistry) beanFactory;
            for (String name : beanFactory.getBeanNamesForType(OdpDataProvider.class, true, false)) {
                registry.removeBeanDefinition(name);
                beanFactory.registerSingleton(name, Mockito.mock(OdpDataProvider.class));
            }
        }
    }

    /** Keeps the nested configuration classes of other test classes out of the component scan. */
    private static final class TestClassesExcludeFilter extends TypeExcludeFilter {

        @Override
        public boolean match(MetadataReader metadataReader, MetadataReaderFactory metadataReaderFactory)
                throws IOException {
            return metadataReader.getResource().getURL().toString().contains("/test-classes/");
        }
    }
}
