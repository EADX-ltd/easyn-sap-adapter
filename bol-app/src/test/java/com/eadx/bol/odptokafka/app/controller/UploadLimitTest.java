package com.eadx.bol.odptokafka.app.controller;

import com.eadx.bol.odptokafka.adapter.table.TableCatalog;
import com.eadx.bol.odptokafka.app.csv.CsvProcessor;
import com.eadx.bol.odptokafka.app.error.http.ControllerExceptionHandler;
import com.eadx.bol.odptokafka.common.configuration.CommonComponentsConfig;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.autoconfigure.ImportAutoConfiguration;
import org.springframework.boot.autoconfigure.http.HttpMessageConvertersAutoConfiguration;
import org.springframework.boot.autoconfigure.jackson.JacksonAutoConfiguration;
import org.springframework.boot.autoconfigure.web.servlet.DispatcherServletAutoConfiguration;
import org.springframework.boot.autoconfigure.web.servlet.MultipartAutoConfiguration;
import org.springframework.boot.autoconfigure.web.servlet.ServletWebServerFactoryAutoConfiguration;
import org.springframework.boot.autoconfigure.web.servlet.WebMvcAutoConfiguration;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.context.annotation.Import;
import org.springframework.core.io.ByteArrayResource;
import org.springframework.http.HttpEntity;
import org.springframework.http.HttpHeaders;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.util.LinkedMultiValueMap;
import org.springframework.util.MultiValueMap;

import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * An upload over the multipart size limit answers 413 with a problem body on the product's CSV import route.
 * The request goes through the product's embedded Jetty, because only the container enforces the limit. The multipart
 * settings are the product's own, read from {@code runtime.properties} through {@code application.properties}; the
 * file limit is lowered only through {@code REQUEST_MAX_FILE_SIZE}, the environment name the product reads, and the
 * request limit keeps its product default. The context holds the web auto-configuration, the real
 * {@link CsvController} with an empty {@link TableCatalog}, the real
 * {@link CsvProcessor} and the application's error handler; nothing of SAP or Kafka, and no mock.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT, classes = UploadLimitTest.Wiring.class,
        properties = {"REQUEST_MAX_FILE_SIZE=1KB", "odp.services.enabled=true"})
class UploadLimitTest {

    /** Four times the lowered file limit, and below the 1MB framework default. */
    private static final int OVERSIZE_BYTES = 4 * 1024;

    /** The product's CSV import route, for a table the empty catalog does not serve. */
    private static final String IMPORT_PATH = "/api/odp/views/ZROUTE_UNSERVED/importCsv";

    @ImportAutoConfiguration({ServletWebServerFactoryAutoConfiguration.class,
            DispatcherServletAutoConfiguration.class, WebMvcAutoConfiguration.class,
            HttpMessageConvertersAutoConfiguration.class, JacksonAutoConfiguration.class,
            MultipartAutoConfiguration.class})
    @Import({ControllerExceptionHandler.class, CsvController.class, TableCatalog.class,
            CsvProcessor.class, CommonComponentsConfig.class})
    static class Wiring {
    }

    @Autowired
    private TestRestTemplate rest;

    @Test
    @DisplayName("an upload over the size limit answers 413 on the CSV import route")
    void oversizeUploadAnswers413() {
        MultiValueMap<String, Object> parts = new LinkedMultiValueMap<>();
        parts.add("file", new ByteArrayResource(new byte[OVERSIZE_BYTES]) {
            @Override
            public String getFilename() {
                return "oversize.csv";
            }
        });
        HttpHeaders headers = new HttpHeaders();
        headers.setContentType(MediaType.MULTIPART_FORM_DATA);

        @SuppressWarnings("rawtypes")
        ResponseEntity<Map> response = rest.postForEntity(IMPORT_PATH, new HttpEntity<>(parts, headers), Map.class);

        assertThat(response.getStatusCode().value()).as("HTTP status of %s", IMPORT_PATH).isEqualTo(413);
        Map<?, ?> body = response.getBody();
        assertThat(body).as("problem body of %s", IMPORT_PATH).isNotNull();
        assertThat(body.get("status")).as("problem status").isEqualTo(413);
        assertThat(body.get("instance")).as("problem instance").isEqualTo(IMPORT_PATH);
        assertThat(body.get("title")).as("problem title").isNotNull();
        assertThat(body.get("message")).as("problem message").isNotNull();
    }
}
