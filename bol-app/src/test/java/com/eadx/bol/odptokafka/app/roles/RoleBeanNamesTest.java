package com.eadx.bol.odptokafka.app.roles;

import com.eadx.bol.odptokafka.app.roles.RoleStartup.Startup;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.util.ClassUtils;

import java.beans.Introspector;
import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeSet;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Starts the whole application in each of three roles and compares the sorted bean names of the started context with
 * the list captured before the library modules stopped scanning ({@code role-beans/<role>.txt}). A bean whose name
 * moved is listed in {@code role-beans/renamed.txt} as {@code old -> new | reason}, or covered by a rule line
 * {@code * -> <package>.** | reason} for the classes of a package that are imported instead of scanned (Spring names an
 * imported class by its fully qualified name, a scanned one by its decapitalised short name); the renames are applied
 * to the captured list before the comparison, a configuration class or component added since the capture is listed as
 * {@code + -> <bean name> | reason} ({@code + <role> -> <bean name> | reason} when only that role holds it), and any
 * other name change fails the test. Each run writes its list to {@code target/role-beans/<role>.txt} and prints it.
 * <p>
 * Roles (bol/README.md "Configuration, roles and environment variables"): {@code web} is the web service
 * ({@code ODP_SERVICES_ENABLED} only), {@code s4} the S/4 service (all four flags), {@code s4-idle} the S/4 scheduler
 * and ODP services without schedulers ticking and without monitoring. Boundaries as in
 * {@link NoRoleStartupTest}: no SAP system or broker is contacted.
 */
class RoleBeanNamesTest {

    static Stream<Arguments> roles() {
        return Stream.of(
                Arguments.of("web", RoleProperties.web()),
                Arguments.of("s4", RoleProperties.s4()),
                Arguments.of("s4-idle", RoleProperties.s4Idle()));
    }

    @ParameterizedTest(name = "the {0} role holds the bean names of role-beans/{0}.txt, renames applied")
    @MethodSource("roles")
    @DisplayName("the role holds the bean names of its baseline, renames applied")
    void roleHoldsBaselineBeanNames(String role, String[] roleProperties) throws IOException {
        Startup startup = RoleStartup.start(roleProperties);
        ConfigurableApplicationContext context = startup.context();
        try {
            assertThat(startup.failure()).as("start-up of the %s role", role).isNull();
            List<String> actual = Arrays.stream(context.getBeanDefinitionNames()).sorted().toList();
            Path written = Path.of("target", "role-beans", role + ".txt");
            Files.createDirectories(written.getParent());
            Files.write(written, actual, StandardCharsets.UTF_8);
            System.out.println("role " + role + ": " + actual.size() + " beans");
            actual.forEach(System.out::println);

            List<String> baseline = resourceLines("/role-beans/" + role + ".txt");
            assertThat(baseline).as("baseline role-beans/%s.txt (copy %s into src/test/resources/role-beans)",
                    role, written).isNotEmpty();
            Renames renames = renames(role);
            List<String> expected = Stream.concat(baseline.stream().map(name -> renames.apply(name, actual)),
                    renames.added().stream()).sorted().toList();

            TreeSet<String> missing = new TreeSet<>(expected);
            missing.removeAll(actual);
            TreeSet<String> extra = new TreeSet<>(actual);
            extra.removeAll(expected);
            assertThat(actual)
                    .as("bean names of the %s role: %d missing (first %s), %d extra (first %s)", role,
                            missing.size(), missing.isEmpty() ? "none" : missing.first(),
                            extra.size(), extra.isEmpty() ? "none" : extra.first())
                    .isEqualTo(expected);
        } finally {
            if (context != null) {
                context.close();
            }
        }
    }

    private static Renames renames(String role) {
        Map<String, String> exact = new LinkedHashMap<>();
        List<String> packageRules = new ArrayList<>();
        List<String> added = new ArrayList<>();
        for (String line : resourceLines("/role-beans/renamed.txt")) {
            assertThat(line).as("rename line '%s' of role-beans/renamed.txt carries a reason", line).contains("|");
            String[] names = line.substring(0, line.indexOf('|')).split("->");
            assertThat(names).as("rename line '%s' of role-beans/renamed.txt", line).hasSize(2);
            String oldName = names[0].trim();
            String newName = names[1].trim();
            if (oldName.startsWith("+")) {
                String onlyRole = oldName.substring(1).trim();
                if (onlyRole.isEmpty() || onlyRole.equals(role)) {
                    added.add(newName);
                }
            } else if (oldName.equals("*")) {
                assertThat(newName).as("rule line '%s' of role-beans/renamed.txt", line).endsWith(".**");
                packageRules.add(newName.substring(0, newName.length() - "**".length()));
            } else {
                exact.put(oldName, newName);
            }
        }
        return new Renames(exact, packageRules, added);
    }

    /**
     * The renames of {@code role-beans/renamed.txt}: exact {@code old -> new} lines, and rule lines
     * {@code * -> <package>.**} that map a captured name to the started bean named by the fully qualified name of a
     * class under that package whose decapitalised short name is the captured name, and the names of configuration
     * classes added since the capture that the given role holds ({@code + -> <bean name>} in every role,
     * {@code + <role> -> <bean name>} in that role only).
     */
    private record Renames(Map<String, String> exact, List<String> packagePrefixes, List<String> added) {

        String apply(String captured, List<String> actual) {
            if (exact.containsKey(captured)) {
                return exact.get(captured);
            }
            if (actual.contains(captured)) {
                return captured;
            }
            List<String> candidates = actual.stream()
                    .filter(name -> packagePrefixes.stream().anyMatch(name::startsWith))
                    .filter(name -> Introspector.decapitalize(ClassUtils.getShortName(name)).equals(captured))
                    .toList();
            return candidates.size() == 1 ? candidates.get(0) : captured;
        }
    }

    private static List<String> resourceLines(String resource) {
        try (InputStream in = RoleBeanNamesTest.class.getResourceAsStream(resource)) {
            if (in == null) {
                return List.of();
            }
            List<String> lines = new ArrayList<>();
            for (String line : new String(in.readAllBytes(), StandardCharsets.UTF_8).split("\n")) {
                String trimmed = line.strip();
                if (!trimmed.isEmpty() && !trimmed.startsWith("#")) {
                    lines.add(trimmed);
                }
            }
            return lines;
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }
}
