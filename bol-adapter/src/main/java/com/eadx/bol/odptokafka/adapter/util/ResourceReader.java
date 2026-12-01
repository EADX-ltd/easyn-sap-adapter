package com.eadx.bol.odptokafka.adapter.util;

import com.eadx.bol.odptokafka.common.exception.BolRuntimeException;
import org.springframework.core.io.ClassPathResource;
import org.springframework.core.io.FileSystemResource;
import org.springframework.core.io.Resource;

/**
 * Resolves a {@code classpath:} or {@code file:} location string to a Spring {@link Resource}.
 */
final class ResourceReader {

    private ResourceReader() {
    }

    /**
     * Returns the resource at {@code resource}, a location of the form {@code classpath:<path>} or
     * {@code file:<path>}; any other prefix throws a {@link BolRuntimeException}.
     *
     * @param resource the location with its {@code classpath} or {@code file} prefix
     * @return the class-path or file-system resource at that location
     */
    public static Resource getResource(String resource) {
        String[] tableNamesArr = resource.split(":");

        return switch (tableNamesArr[0]) {
            case "classpath" -> new ClassPathResource(tableNamesArr[1]);
            case "file" -> new FileSystemResource(tableNamesArr[1]);
            default -> throw BolRuntimeException.withMessage("Unexpected value: " + tableNamesArr[0]);
        };
    }
}
