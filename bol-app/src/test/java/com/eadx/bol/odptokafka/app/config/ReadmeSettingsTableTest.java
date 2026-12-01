package com.eadx.bol.odptokafka.app.config;

import org.assertj.core.api.SoftAssertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.config.BeanDefinition;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.Name;
import org.springframework.context.annotation.ClassPathScanningCandidateComponentProvider;
import org.springframework.core.type.filter.AnnotationTypeFilter;
import org.springframework.util.ClassUtils;

import java.io.IOException;
import java.io.Reader;
import java.lang.reflect.Constructor;
import java.lang.reflect.Parameter;
import java.lang.reflect.RecordComponent;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The settings table of the README section "Configuration, roles and environment variables" agrees with the
 * properties files: every key defined in them has a row naming its Spring Boot environment name and each variable of
 * its placeholder, every row names a key that is defined there and read by a module, the stated count equals the
 * rows, and a "Renamed settings" list gives the old and the new name of every renamed key. README, the properties
 * files and the main sources of the modules ({@code bol-common}, {@code bol-adapter}, {@code bol-app}) are read as
 * files, relative to the bol-app module directory (the test's working directory). A key bound by a
 * {@code @ConfigurationProperties} record on the classpath of {@code bol-app} counts as read, without a literal in
 * the sources.
 */
class ReadmeSettingsTableTest {

    private static final Path ROOT = Path.of("..");
    private static final String SECTION = "## Configuration, roles and environment variables";
    private static final List<Path> PROPERTIES_FILES = List.of(
            ROOT.resolve("bol-common/src/main/resources/common.properties"),
            ROOT.resolve("bol-adapter/src/main/resources/generated.properties"),
            ROOT.resolve("bol-adapter/src/main/resources/application-ms.properties"),
            ROOT.resolve("bol-app/src/main/resources/runtime.properties"));
    /** The modules whose main sources are searched for the keys a row names. */
    private static final List<String> MODULES = List.of("bol-common", "bol-adapter", "bol-app");
    /** Keys bound by Spring Boot or a library it configures, read without a literal in this repo's sources. */
    private static final List<String> BOOT_PREFIXES = List.of("spring.", "server.", "management.", "logging.", "springdoc.");
    /**
     * SNC and pool keys are read under SAP JCo's own property names, through the {@code DestinationDataProvider}
     * constants listed in {@code OdpDataProviderImpl.OPTIONAL_SETTINGS} (bol-adapter) and copied into the JCo
     * properties by the constructor's loop over that list, so the key text does not appear in the sources.
     */
    private static final List<String> JCO_CONSTANT_PREFIXES = List.of("jco.client.snc_", "jco.destination.");
    /** Package scanned for {@code @ConfigurationProperties} records, whose bound keys count as read. */
    private static final String BASE_PACKAGE = "com.eadx.bol.odptokafka";
    /**
     * The renamed settings: old name, new name.
     */
    private static final Map<String, String> RENAMED = Map.of(
            "application.sheduler.s4.fullLoadViewList", "application.scheduler.s4.full-load-view-list",
            "package.size.killo.byte", "sap.package-size-bytes",
            "s4.task.list.weekDay", "s4.task.list.week-day",
            "s4.task.list.everyDay", "s4.task.list.every-day",
            "sap.retry.backoff.initialIntervalMs", "sap.retry.backoff.initial-interval-ms",
            "sap.retry.backoff.maxIntervalMs", "sap.retry.backoff.max-interval-ms",
            "sap.retry.maxAttempts", "sap.retry.max-attempts");

    private static final Pattern BACKTICKED = Pattern.compile("`([^`]+)`");
    private static final Pattern ENV_NAME = Pattern.compile("[A-Z][A-Z0-9_]+");
    private static final Pattern PLACEHOLDER = Pattern.compile("\\$\\{([A-Z][A-Z0-9_]*):");
    private static final Pattern COUNT = Pattern.compile("All (\\d+) (settings|variables)");

    private static Map<String, List<String>> definedValues;
    private static List<Row> rows;
    private static Integer statedCount;
    private static List<String> renamedList;
    private static String sources;
    private static Set<String> boundKeys;

    @BeforeAll
    static void readFiles() throws IOException {
        definedValues = new LinkedHashMap<>();
        for (Path file : PROPERTIES_FILES) {
            Properties properties = new Properties();
            try (Reader reader = Files.newBufferedReader(file, StandardCharsets.UTF_8)) {
                properties.load(reader);
            }
            properties.stringPropertyNames().stream()
                    .filter(key -> !key.equals("spring.config.import"))
                    .forEach(key -> definedValues.computeIfAbsent(key, k -> new ArrayList<>())
                            .add(properties.getProperty(key)));
        }
        readReadme(Files.readAllLines(ROOT.resolve("README.md"), StandardCharsets.UTF_8));
        sources = readSources();
        boundKeys = readBoundKeys();
    }

    /**
     * The keys bound by the {@code @ConfigurationProperties} records under {@code com.eadx.bol.odptokafka}: the
     * record's prefix joined with each component name in kebab case, or the {@link Name} of its constructor
     * parameter where it has one, recursing into components that are records.
     */
    private static Set<String> readBoundKeys() {
        ClassPathScanningCandidateComponentProvider scanner = new ClassPathScanningCandidateComponentProvider(false);
        scanner.addIncludeFilter(new AnnotationTypeFilter(ConfigurationProperties.class));
        Set<String> keys = new LinkedHashSet<>();
        for (BeanDefinition candidate : scanner.findCandidateComponents(BASE_PACKAGE)) {
            Class<?> type = ClassUtils.resolveClassName(candidate.getBeanClassName(),
                    ReadmeSettingsTableTest.class.getClassLoader());
            ConfigurationProperties annotation = type.getAnnotation(ConfigurationProperties.class);
            String prefix = annotation.prefix().isEmpty() ? annotation.value() : annotation.prefix();
            addRecordKeys(prefix, type, keys);
        }
        return keys;
    }

    private static Constructor<?> canonicalConstructor(Class<?> type, RecordComponent[] components) {
        try {
            return type.getDeclaredConstructor(Arrays.stream(components).map(RecordComponent::getType)
                    .toArray(Class<?>[]::new));
        } catch (NoSuchMethodException e) {
            throw new IllegalStateException("record without canonical constructor: " + type.getName(), e);
        }
    }

    private static void addRecordKeys(String prefix, Class<?> type, Set<String> keys) {
        RecordComponent[] components = type.getRecordComponents();
        if (components == null) {
            return;
        }
        Parameter[] parameters = canonicalConstructor(type, components).getParameters();
        for (int i = 0; i < components.length; i++) {
            RecordComponent component = components[i];
            Name name = parameters[i].getAnnotation(Name.class);
            String key = prefix + "." + (name != null ? name.value()
                    : component.getName().replaceAll("([A-Z])", "-$1").toLowerCase(Locale.ROOT));
            if (component.getType().isRecord()) {
                addRecordKeys(key, component.getType(), keys);
            } else {
                keys.add(key);
            }
        }
    }

    private static void readReadme(List<String> lines) {
        int start = lines.indexOf(SECTION);
        assertThat(start).as("README section %s", SECTION).isNotNegative();
        int end = start + 1;
        while (end < lines.size() && !lines.get(end).startsWith("## ")) {
            end++;
        }
        List<String> section = lines.subList(start + 1, end);
        statedCount = section.stream().map(COUNT::matcher).filter(Matcher::find)
                .map(matcher -> Integer.valueOf(matcher.group(1))).findFirst().orElse(null);
        int tableStart = 0;
        while (tableStart < section.size() && !section.get(tableStart).startsWith("|")) {
            tableStart++;
        }
        rows = new ArrayList<>();
        // header and separator line skipped
        for (int i = tableStart + 2; i < section.size() && section.get(i).startsWith("|"); i++) {
            rows.add(Row.parse(section.get(i)));
        }
        renamedList = new ArrayList<>();
        int renamed = section.indexOf("### Renamed settings");
        for (int i = renamed + 1; renamed >= 0 && i < section.size() && !section.get(i).startsWith("#"); i++) {
            renamedList.add(section.get(i));
        }
    }

    private static String readSources() throws IOException {
        StringBuilder text = new StringBuilder();
        List<Path> roots = MODULES.stream().map(module -> ROOT.resolve(module).resolve("src/main/java"))
                .filter(Files::isDirectory).toList();
        for (Path root : roots) {
            try (Stream<Path> files = Files.walk(root)) {
                for (Path file : files.filter(f -> f.toString().endsWith(".java") || f.toString().endsWith(".ftl")).toList()) {
                    text.append(Files.readString(file, StandardCharsets.UTF_8)).append('\n');
                }
            }
        }
        return text.toString();
    }

    private static String bootName(String key) {
        return key.replace('.', '_').replace("-", "").toUpperCase(Locale.ROOT);
    }

    private static Row rowOf(String key) {
        return rows.stream().filter(row -> key.equals(row.key())).findFirst().orElse(null);
    }

    @Test
    @DisplayName("every defined key has a row")
    void everyDefinedKeyHasARow() {
        Set<String> missing = new LinkedHashSet<>(definedValues.keySet());
        rows.forEach(row -> missing.remove(row.key()));
        assertThat(missing).as("defined keys without a README row").isEmpty();
    }

    @Test
    @DisplayName("every placeholder variable is listed in its key's row")
    void everyPlaceholderVariableIsListed() {
        SoftAssertions softly = new SoftAssertions();
        definedValues.forEach((key, values) -> values.forEach(value -> {
            Matcher matcher = PLACEHOLDER.matcher(value);
            while (matcher.find()) {
                Row row = rowOf(key);
                softly.assertThat(row == null ? Set.of() : row.envNames())
                        .as("row of %s lists %s", key, matcher.group(1)).contains(matcher.group(1));
            }
        }));
        softly.assertAll();
    }

    @Test
    @DisplayName("every row lists the Spring Boot name of its key")
    void everyRowListsTheBootName() {
        SoftAssertions softly = new SoftAssertions();
        rows.forEach(row -> softly.assertThat(row.envNames())
                .as("row of %s lists %s", row.key(), bootName(row.key())).contains(bootName(row.key())));
        softly.assertAll();
    }

    @Test
    @DisplayName("every row names a key defined in a file and read")
    void everyRowNamesADefinedAndReadKey() {
        SoftAssertions softly = new SoftAssertions();
        rows.forEach(row -> {
            String key = row.key();
            softly.assertThat(definedValues).as("row key %s is defined in a properties file", key).containsKey(key);
            boolean read = key != null && (BOOT_PREFIXES.stream().anyMatch(key::startsWith)
                    || JCO_CONSTANT_PREFIXES.stream().anyMatch(key::startsWith)
                    || sources.contains(key)
                    || boundKeys.contains(key));
            softly.assertThat(read).as("row key %s is read by the sources or by Spring Boot", key).isTrue();
        });
        softly.assertAll();
    }

    @Test
    @DisplayName("the stated count equals the rows")
    void theStatedCountEqualsTheRows() {
        assertThat(statedCount).as("count stated above the README table").isEqualTo(rows.size());
    }

    @Test
    @DisplayName("the renamed-settings list gives old and new name of every renamed key")
    void theRenamedListGivesEveryPair() {
        SoftAssertions softly = new SoftAssertions();
        RENAMED.forEach((oldName, newName) -> softly.assertThat(renamedList)
                .as("renamed-settings line naming %s and %s", oldName, newName)
                .anyMatch(line -> line.contains("`" + oldName + "`") && line.contains("`" + newName + "`")));
        softly.assertAll();
    }

    /** One table row: its key (first backticked token with a lower-case letter and a dot) and its variable names. */
    private record Row(String key, Set<String> envNames) {

        static Row parse(String line) {
            String key = null;
            Set<String> envNames = new LinkedHashSet<>();
            Matcher matcher = BACKTICKED.matcher(line);
            while (matcher.find()) {
                String token = matcher.group(1);
                if (key == null && token.contains(".") && !token.equals(token.toUpperCase(Locale.ROOT))) {
                    key = token;
                }
                if (ENV_NAME.matcher(token).matches()) {
                    envNames.add(token);
                }
            }
            return new Row(key, envNames);
        }
    }
}
