package com.eadx.bol.odptokafka.app;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.TestPropertySource;
import org.springframework.web.bind.annotation.RequestMethod;
import org.springframework.web.servlet.mvc.method.RequestMappingInfo;
import org.springframework.web.servlet.mvc.method.annotation.RequestMappingHandlerMapping;

import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.util.Set;
import java.util.TreeSet;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Starts the SAP-side application alone, with the S/4 scheduler, the ODP services and monitoring on, and reads the
 * routes its handler mapping holds: it maps exactly the route table below under {@code /api/}, and every
 * {@code /api/} route of the route baseline stays mapped.
 * <p>
 * Boundaries, as in the role context tests: no SAP call, every Kafka address points at a closed local port, the schema
 * registry is Confluent's in-memory {@code mock://} registry.
 */
@SpringBootTest(classes = OdpToKafkaApplication.class, webEnvironment = SpringBootTest.WebEnvironment.MOCK)
@TestPropertySource(properties = {
        "s4.scheduler.enabled=true",
        "schedulers.enabled=false",
        "odp.services.enabled=true",
        "monitoring.enabled=true",
        SapPlaceholders.HOST,
        SapPlaceholders.CLIENT,
        SapPlaceholders.SYSNR,
        "spring.kafka.bootstrap-servers=localhost:1",
        "spring.kafka.producer.bootstrap-servers=localhost:1",
        "spring.kafka.properties.bootstrap.servers=localhost:1",
        "spring.kafka.properties.schema.registry.url=mock://sap-side-routes",
        // the basic-auth user store refuses empty values; deployed roles get them from the environment
        "application.basic.auth.username=role-test",
        "application.basic.auth.password=role-test",
        "application.basic.auth.read.username=role-test-reader",
        "application.basic.auth.read.password=role-test-reader"
})
@DirtiesContext
class SapSideRoutesTest {

    /**
     * The route table, as method and pattern: the {@code @*Mapping} annotations of the controllers, under their
     * class-level {@code api/odp} path. The two {@code GET /tables} mappings (with and without {@code search}) are one
     * entry here.
     */
    private static final Set<String> API_ROUTES = Set.of(
            "GET /api/odp/full-loads/{id}",
            "GET /api/odp/fullLoads/{id}",
            "GET /api/odp/operations/{id}",
            "GET /api/odp/tables",
            "GET /api/odp/tables/{searchString}",
            "GET /api/odp/tables/{tableName}/record-count",
            "GET /api/odp/tables/{tableName}/view",
            "GET /api/odp/tables/{tableName}/xsd",
            "GET /api/odp/views",
            "GET /api/odp/views/xsd",
            "GET /api/odp/views/{tableName}/recordCount",
            "GET /api/odp/views/{viewName}/xsd",
            "POST /api/odp/maintenance/views/{name}/reset",
            "POST /api/odp/tables/resets",
            "POST /api/odp/tables/{tableName}/full-loads",
            "POST /api/odp/tables/{tableName}/records",
            "POST /api/odp/tables/{tableName}/resets",
            "POST /api/odp/tables/{tableName}/view",
            "POST /api/odp/views",
            "POST /api/odp/views/createAlt",
            "POST /api/odp/views/resetAll",
            "POST /api/odp/views/{tableName}",
            "POST /api/odp/views/{tableName}/importCsv",
            "POST /api/odp/views/{tableName}/reset",
            "POST /api/odp/views/{tableName}/{isMaster}",
            "PUT /api/odp/views/{tableName}/fullLoad");

    @Autowired
    @Qualifier("requestMappingHandlerMapping")
    private RequestMappingHandlerMapping handlerMapping;

    @Test
    @DisplayName("The SAP-side application alone maps exactly its route table under /api/")
    void mapsExactlyItsRouteTable() {
        Set<String> apiRoutes = new TreeSet<>();
        for (String route : mappedRoutes()) {
            if (route.split(" ")[1].startsWith("/api/")) {
                apiRoutes.add(route);
            }
        }

        assertThat(apiRoutes).as("/api/ routes mapped by the SAP-side application")
                .containsExactlyInAnyOrderElementsOf(API_ROUTES);
    }

    @Test
    @DisplayName("The SAP-side application alone maps every /api/ route of the baseline")
    void mapsEveryApiRouteOfTheBaseline() throws IOException {
        Set<String> expected = new TreeSet<>();
        try (InputStream in = SapSideRoutesTest.class.getResourceAsStream("/routes/handler-mappings.txt")) {
            assertThat(in).as("route baseline routes/handler-mappings.txt").isNotNull();
            for (String line : new String(in.readAllBytes(), StandardCharsets.UTF_8).split("\n")) {
                String[] fields = line.trim().split(" ");
                if (fields.length > 1 && fields[1].startsWith("/api/")) {
                    expected.add(fields[0] + " " + fields[1]);
                }
            }
        }
        Set<String> missing = new TreeSet<>(expected);
        missing.removeAll(mappedRoutes());

        assertThat(expected).as("/api/ routes in the baseline").isNotEmpty();
        assertThat(missing).as("/api/ routes of the baseline the SAP-side application does not map").isEmpty();
    }

    private Set<String> mappedRoutes() {
        Set<String> routes = new TreeSet<>();
        for (RequestMappingInfo info : handlerMapping.getHandlerMethods().keySet()) {
            for (RequestMethod method : info.getMethodsCondition().getMethods()) {
                for (String pattern : info.getPatternValues()) {
                    routes.add(method.name() + " " + pattern);
                }
            }
        }
        return routes;
    }
}
