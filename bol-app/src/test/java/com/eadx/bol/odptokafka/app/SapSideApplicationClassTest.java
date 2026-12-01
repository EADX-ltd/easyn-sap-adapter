package com.eadx.bol.odptokafka.app;

import com.eadx.bol.odptokafka.common.configuration.BasicAuthRestConfig;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.annotation.Import;
import org.springframework.kafka.annotation.EnableKafka;

import java.io.IOException;
import java.lang.annotation.Annotation;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;

/**
 * The SAP-side application class {@link OdpToKafkaApplication} keeps {@code @SpringBootApplication},
 * {@code @Import(BasicAuthRestConfig.class)} and {@code @EnableKafka} and nothing else, and imports only the types
 * those annotations and its {@code main} method need. Read by reflection and from the class's source file under the
 * module base directory.
 */
class SapSideApplicationClassTest {

    /** The source file of the application class, relative to the module base directory (the test's working directory). */
    private static final Path SOURCE =
            Path.of("src/main/java/com/eadx/bol/odptokafka/app/OdpToKafkaApplication.java");

    /** The import lines of the application class: the annotations it carries and the Spring Boot launcher. */
    private static final List<String> IMPORTS = List.of(
            "import com.eadx.bol.odptokafka.common.configuration.BasicAuthRestConfig;",
            "import org.springframework.boot.SpringApplication;",
            "import org.springframework.boot.autoconfigure.SpringBootApplication;",
            "import org.springframework.context.annotation.Import;",
            "import org.springframework.kafka.annotation.EnableKafka;");

    @Test
    @DisplayName("The SAP-side application class carries exactly its three annotations")
    void carriesExactlyItsThreeAnnotations() {
        Set<Class<? extends Annotation>> annotations = Arrays.stream(OdpToKafkaApplication.class.getDeclaredAnnotations())
                .map(Annotation::annotationType)
                .collect(Collectors.toSet());
        assertEquals(Set.of(SpringBootApplication.class, Import.class, EnableKafka.class), annotations,
                "runtime annotations of OdpToKafkaApplication");
    }

    @Test
    @DisplayName("The SAP-side application class imports exactly the types it names")
    void importsExactlyTheTypesItNames() throws IOException {
        List<String> importLines = Files.readAllLines(SOURCE, StandardCharsets.UTF_8).stream()
                .map(String::trim)
                .filter(line -> line.startsWith("import "))
                .toList();
        assertEquals(IMPORTS, importLines, "import lines of OdpToKafkaApplication");

        Import imports = OdpToKafkaApplication.class.getAnnotation(Import.class);
        assertNotNull(imports, "OdpToKafkaApplication carries no @Import");
        assertEquals(List.of(BasicAuthRestConfig.class), List.of(imports.value()),
                "@Import value of OdpToKafkaApplication");
    }
}
