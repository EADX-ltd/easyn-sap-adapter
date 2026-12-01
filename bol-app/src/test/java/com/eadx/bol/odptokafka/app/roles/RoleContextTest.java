package com.eadx.bol.odptokafka.app.roles;

import com.eadx.bol.odptokafka.app.OdpToKafkaApplication;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.ApplicationContext;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.TestPropertySource;

/**
 * Loads the whole application context the way one deployed role does, with no SAP system or broker
 * contacted. Each subclass adds its role's flag set (bol/README.md "Configuration, roles
 * and environment variables") and gets a context of its own.
 * <p>
 * Boundaries: producers and consumers are created lazily and never are; every Kafka address points at a
 * closed local port, so an attempt to connect would show as a refused connection in the log; the schema
 * registry is Confluent's in-memory {@code mock://} registry. Each context is closed after its class, so the
 * role's scheduled tasks never tick while later test classes run.
 */
@SpringBootTest(classes = OdpToKafkaApplication.class, webEnvironment = SpringBootTest.WebEnvironment.MOCK)
@TestPropertySource(properties = {
        "spring.kafka.bootstrap-servers=localhost:1",
        "spring.kafka.producer.bootstrap-servers=localhost:1",
        "spring.kafka.properties.bootstrap.servers=localhost:1",
        "spring.kafka.properties.schema.registry.url=mock://roles",
        // the basic-auth user store refuses empty values; deployed roles get them from the environment
        "application.basic.auth.username=role-test",
        "application.basic.auth.password=role-test",
        "application.basic.auth.read.username=role-test-reader",
        "application.basic.auth.read.password=role-test-reader"
})
@DirtiesContext
abstract class RoleContextTest {

    @Autowired
    protected ApplicationContext context;

    protected int beansOf(Class<?> type) {
        return context.getBeanNamesForType(type).length;
    }
}
