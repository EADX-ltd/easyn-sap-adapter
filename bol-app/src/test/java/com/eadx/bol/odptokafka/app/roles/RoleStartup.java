package com.eadx.bol.odptokafka.app.roles;

import com.eadx.bol.odptokafka.app.OdpToKafkaApplication;
import org.springframework.boot.Banner;
import org.springframework.boot.WebApplicationType;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.context.ApplicationContextInitializer;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.test.context.TestPropertySource;

import java.util.Arrays;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Predicate;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.catchThrowable;

/**
 * Starts the whole application as deployed, with the {@link RoleContextTest} properties, a random port and the role
 * properties a test names, all as command-line arguments, and with the boundaries of {@link NoRoleStartupTest};
 * returns the started context or the failure that stopped it. Shared by the start-up tests of this package.
 */
final class RoleStartup {

    private RoleStartup() {
    }

    /** The context started, or the failure that stopped it. */
    record Startup(ConfigurableApplicationContext context, Throwable failure) {
    }

    /** Starts the application with the given role properties and the test boundaries. */
    static Startup start(String... roleProperties) {
        return run(new ApplicationContextInitializer<?>[] {new NoRoleStartupTest.BoundaryInitializer()}, key -> false,
                roleProperties);
    }

    /** Starts the application with the given role properties, the test boundaries and one further initializer. */
    static Startup startWith(ApplicationContextInitializer<ConfigurableApplicationContext> extra, String... roleProperties) {
        return startWithout(key -> false, extra, roleProperties);
    }

    /**
     * Starts the application like {@link #startWith}, without the {@link RoleContextTest} properties whose key the
     * predicate drops.
     */
    static Startup startWithout(Predicate<String> dropped, ApplicationContextInitializer<ConfigurableApplicationContext> extra,
            String... roleProperties) {
        return run(new ApplicationContextInitializer<?>[] {new NoRoleStartupTest.BoundaryInitializer(), extra},
                dropped, roleProperties);
    }

    private static Startup run(ApplicationContextInitializer<?>[] initializers, Predicate<String> dropped,
            String... roleProperties) {
        String[] args = Stream.concat(
                        Arrays.stream(RoleContextTest.class.getAnnotation(TestPropertySource.class).properties())
                                .filter(property -> !dropped.test(property.substring(0, property.indexOf('=')))),
                        Stream.concat(Stream.of("server.port=0"), Arrays.stream(roleProperties)))
                .map(property -> "--" + property)
                .toArray(String[]::new);
        SpringApplicationBuilder builder = new SpringApplicationBuilder(OdpToKafkaApplication.class)
                .web(WebApplicationType.SERVLET)
                .bannerMode(Banner.Mode.OFF)
                .registerShutdownHook(false)
                .initializers(initializers);
        AtomicReference<ConfigurableApplicationContext> started = new AtomicReference<>();
        Throwable failure = catchThrowable(() -> started.set(builder.run(args)));
        return new Startup(started.get(), failure);
    }
}
