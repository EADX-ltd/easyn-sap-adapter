package com.eadx.bol.odptokafka.adapter.util;

import com.eadx.bol.odptokafka.common.exception.BolRuntimeException;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.core.io.ClassPathResource;
import org.springframework.core.io.FileSystemResource;
import org.springframework.core.io.Resource;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * {@link ResourceReader} resolves a {@code classpath:} location to a class-path resource, a {@code file:} location to a
 * file-system resource, and fails on any other prefix. The class-path file is a resource of this test tree; the file is
 * written to a temporary directory.
 */
class ResourceReaderTest {

    @Test
    @DisplayName("a classpath location resolves to the class-path resource")
    void classpathLocationResolvesToTheClassPathResource() {
        Resource resource = ResourceReader.getResource("classpath:application.properties");

        ClassPathResource classPathResource = assertInstanceOf(ClassPathResource.class, resource,
                "resource of a classpath location");
        assertEquals("application.properties", classPathResource.getPath(), "path of the class-path resource");
        assertTrue(resource.exists(), "the class-path resource of the test tree exists");
    }

    @Test
    @DisplayName("a file location resolves to the file-system resource")
    void fileLocationResolvesToTheFileSystemResource(@TempDir Path dir) throws IOException {
        Path file = Files.writeString(dir.resolve("tables.txt"), "T001\n");

        Resource resource = ResourceReader.getResource("file:" + file);

        FileSystemResource fileSystemResource = assertInstanceOf(FileSystemResource.class, resource,
                "resource of a file location");
        assertEquals(file.toString(), fileSystemResource.getPath(), "path of the file-system resource");
        assertEquals("T001\n", resource.getContentAsString(StandardCharsets.UTF_8),
                "content read through the file-system resource");
    }

    @Test
    @DisplayName("any other prefix fails naming the prefix")
    void anyOtherPrefixFails() {
        BolRuntimeException error = assertThrows(BolRuntimeException.class,
                () -> ResourceReader.getResource("http:tables.txt"));

        assertEquals("Unexpected value: http", error.getMessage(), "message of the unknown prefix failure");
    }
}
