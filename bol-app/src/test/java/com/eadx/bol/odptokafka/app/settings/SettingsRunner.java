package com.eadx.bol.odptokafka.app.settings;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.core.env.MutablePropertySources;
import org.springframework.core.env.StandardEnvironment;
import org.springframework.core.env.SystemEnvironmentPropertySource;
import org.springframework.core.io.ClassPathResource;
import org.springframework.core.io.support.ResourcePropertySource;

/**
 * Builds the {@link ApplicationContextRunner} of the settings binding tests: the shipped properties files
 * of the modules ({@code common.properties}, {@code generated.properties}, {@code runtime.properties}) are added
 * from the classpath as the last property sources, and the given environment variables, when there are any, as a system-environment
 * source ahead of all others, so Spring Boot's relaxed environment names apply and win over the files, as they do in
 * production. The machine's own environment variables and system properties are removed, so a value exported where
 * the tests run does not reach a binding.
 */
public final class SettingsRunner {

    private static final List<String> SHIPPED_FILES = List.of("common.properties", "generated.properties",
            "runtime.properties");
    /** Ends in {@code -systemEnvironment}, so Spring Boot maps relaxed environment names onto this source. */
    private static final String ENV_SOURCE = "settings-test-systemEnvironment";

    private SettingsRunner() {
    }

    public static ApplicationContextRunner withFiles() {
        return withEnv(Map.of());
    }

    public static ApplicationContextRunner withEnv(Map<String, String> env) {
        return withFiles(List.of(), env);
    }

    /**
     * Like {@link #withEnv(Map)} with the given profile active: its file {@code application-<profile>.properties}
     * is added ahead of the shipped files, so its keys win over theirs, as a profile file does in production.
     */
    public static ApplicationContextRunner withProfile(String profile, Map<String, String> env) {
        return withFiles(List.of("application-" + profile + ".properties"), env)
                .withInitializer(context -> context.getEnvironment().setActiveProfiles(profile));
    }

    private static ApplicationContextRunner withFiles(List<String> profileFiles, Map<String, String> env) {
        return new ApplicationContextRunner().withInitializer(context -> {
            MutablePropertySources sources = context.getEnvironment().getPropertySources();
            // the machine's own environment and system properties would fill the files' ${VAR:default} placeholders
            sources.remove(StandardEnvironment.SYSTEM_ENVIRONMENT_PROPERTY_SOURCE_NAME);
            sources.remove(StandardEnvironment.SYSTEM_PROPERTIES_PROPERTY_SOURCE_NAME);
            if (!env.isEmpty()) {
                sources.addFirst(new SystemEnvironmentPropertySource(ENV_SOURCE, new LinkedHashMap<>(env)));
            }
            for (String file : Stream.concat(profileFiles.stream(), SHIPPED_FILES.stream()).toList()) {
                try {
                    sources.addLast(new ResourcePropertySource(file, new ClassPathResource(file)));
                } catch (IOException e) {
                    throw new UncheckedIOException("properties file " + file, e);
                }
            }
        });
    }
}
