package com.eadx.bol.odptokafka.app;

import com.eadx.bol.odptokafka.adapter.sample.SampleTable;
import org.assertj.core.api.SoftAssertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.core.env.MutablePropertySources;
import org.springframework.core.env.PropertiesPropertySource;
import org.springframework.core.env.PropertySourcesPropertyResolver;
import org.springframework.core.io.ClassPathResource;
import org.springframework.core.io.support.PropertiesLoaderUtils;

import java.io.IOException;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Properties;
import java.util.Set;

/**
 * The defaults of {@code runtime.properties} are installation-neutral: no table-list property names a table or view
 * of its own. Each {@code ${VAR:default}} is resolved over the file alone, so the machine's environment plays no part.
 */
class RuntimePropertiesDefaultsTest {

    /** The properties whose values are lists of table or view names. */
    private static final List<String> TABLE_LIST_KEYS = List.of(
            "application.scheduler.s4.full-load-view-list",
            "s4.statistics.tables.exclude");

    private static Properties properties;
    private static PropertySourcesPropertyResolver resolver;

    @BeforeAll
    static void load() throws IOException {
        properties = PropertiesLoaderUtils.loadProperties(new ClassPathResource("runtime.properties"));
        MutablePropertySources sources = new MutablePropertySources();
        sources.addLast(new PropertiesPropertySource("runtime.properties", properties));
        resolver = new PropertySourcesPropertyResolver(sources);
        resolver.setIgnoreUnresolvableNestedPlaceholders(true);
    }

    @Test
    @DisplayName("the table-list properties default to empty")
    void tableListPropertiesDefaultToEmpty() {
        SoftAssertions softly = new SoftAssertions();
        for (String key : TABLE_LIST_KEYS) {
            softly.assertThat(properties).as(key).containsKey(key);
            softly.assertThat(resolver.getProperty(key, "")).as(key).isEmpty();
        }
        softly.assertAll();
    }

    @Test
    @DisplayName("no runtime.properties default names the sample table or view")
    void noDefaultNamesTheSampleTableOrView() {
        Set<String> names = new HashSet<>();
        for (SampleTable type : SampleTable.values()) {
            names.add(type.getTableName());
            names.add(type.getViewName());
            names.add(type.getViewName().replaceAll("\\$.*$", ""));
        }
        SoftAssertions softly = new SoftAssertions();
        for (String key : properties.stringPropertyNames()) {
            String value = resolver.getProperty(key, "");
            Arrays.stream(value.split(","))
                    .map(String::trim)
                    .forEach(entry -> softly.assertThat(names)
                            .as(key + " names the sample table or view")
                            .doesNotContain(entry));
        }
        softly.assertAll();
    }
}
