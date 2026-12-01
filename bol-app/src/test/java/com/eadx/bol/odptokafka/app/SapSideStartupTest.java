package com.eadx.bol.odptokafka.app;

import com.eadx.bol.odptokafka.adapter.odp.OdpConnector;
import com.eadx.bol.odptokafka.adapter.odp.OdpDataProvider;
import com.eadx.bol.odptokafka.adapter.table.SapTable;
import com.eadx.bol.odptokafka.adapter.table.TableCatalog;
import com.eadx.bol.odptokafka.adapter.tasks.base.DeltaSchedulerTasks;
import com.eadx.bol.odptokafka.adapter.tasks.slot.LoadListener;
import com.eadx.bol.odptokafka.adapter.tasks.slot.S4SlotTaskFactory;
import com.eadx.bol.odptokafka.app.replay.NativeJcoLibrary;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.mock.mockito.MockBean;
import org.springframework.context.ApplicationContext;
import org.springframework.core.env.Environment;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.TestPropertySource;
import org.springframework.test.util.ReflectionTestUtils;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.MvcResult;

import java.nio.charset.StandardCharsets;
import java.util.HashSet;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;

/**
 * The SAP-side application {@link OdpToKafkaApplication} started alone, with nothing added to its class path: its
 * liveness and readiness probes answer UP and hold only the two checks {@code livenessState}
 * and {@code readinessState}. The role is the S/4 extraction role with the sample table on, the generic delta
 * scheduler on under {@code s4.scheduler.enabled} and its ticks off under {@code schedulers.enabled}; no load listener
 * bean is declared, so the slot loads keep the default listener.
 * <p>
 * Boundaries as in the role context tests: every Kafka address points at a closed local port, the schema
 * registry is Confluent's in-memory {@code mock://} registry, SAP is a mocked data provider and connector.
 */
@SpringBootTest(classes = OdpToKafkaApplication.class, webEnvironment = SpringBootTest.WebEnvironment.MOCK)
@SapPlaceholders.Applied
@TestPropertySource(properties = {
        "bol.sample.enabled=true",
        "s4.scheduler.enabled=true",
        "schedulers.enabled=false",
        "odp.services.enabled=true",
        "monitoring.enabled=false",
        "spring.kafka.bootstrap-servers=localhost:1",
        "spring.kafka.producer.bootstrap-servers=localhost:1",
        "spring.kafka.properties.bootstrap.servers=localhost:1",
        "spring.kafka.properties.schema.registry.url=mock://sap-side",
        // the basic-auth user store refuses empty values; deployed instances get them from the environment
        "application.basic.auth.username=sap-side",
        "application.basic.auth.password=sap-side",
        "application.basic.auth.read.username=sap-side-reader",
        "application.basic.auth.read.password=sap-side-reader",
        // each probe group lists its members in the response, so the test sees which checks it holds
        "management.endpoint.health.group.liveness.show-components=always",
        "management.endpoint.health.group.readiness.show-components=always"
})
@AutoConfigureMockMvc
@DirtiesContext
@ExtendWith(NativeJcoLibrary.class)
class SapSideStartupTest {

    private static final String LIVENESS = "management.endpoint.health.group.liveness.include";
    private static final String READINESS = "management.endpoint.health.group.readiness.include";

    /** The sample table, named as the directory of the sample recording under {@code replay/sample/}. */
    private static final String SAMPLE_TABLE = "C_SALESORGANIZATIONDEX";

    /** The switch of the generic delta scheduler. */
    private static final String DELTA_SCHEDULER_SWITCH = "s4.scheduler.enabled";

    /** SAP boundary: the real provider opens the JCo destination at start-up. */
    @MockBean
    private OdpDataProvider odpDataProvider;

    /** SAP record-count port. */
    @MockBean
    private OdpConnector odpConnector;

    @Autowired
    private Environment environment;

    @Autowired
    private MockMvc mvc;

    @Autowired
    private ApplicationContext context;

    @Test
    @DisplayName("The SAP-side application alone starts with health UP in the groups livenessState and readinessState")
    void sapSideAloneIsUpWithItsTwoGroups() throws Exception {
        assertProbe("/actuator/health/liveness", Set.of("livenessState"));
        assertProbe("/actuator/health/readiness", Set.of("readinessState"));

        assertThat(environment.getProperty(LIVENESS)).as(LIVENESS).isEqualTo("livenessState");
        assertThat(environment.getProperty(READINESS)).as(READINESS).isEqualTo("readinessState");
    }

    @Test
    @DisplayName("The SAP-side application alone lists the sample table in its catalog")
    void sapSideAloneListsTheSampleTable() {
        TableCatalog catalog = context.getBean(TableCatalog.class);

        assertThat(catalog.tables()).extracting(SapTable::name).as("tables of the catalog")
                .containsExactly(SAMPLE_TABLE);
        assertThat(catalog.service(SAMPLE_TABLE)).as("ODP service of the sample table").isPresent();
    }

    @Test
    @DisplayName("The SAP-side application alone uses the default load listener")
    void sapSideAloneUsesTheDefaultLoadListener() {
        assertThat(context.getBeanNamesForType(LoadListener.class)).as("load listener beans").isEmpty();
        assertThat(ReflectionTestUtils.getField(context.getBean(S4SlotTaskFactory.class), "loadListener"))
                .as("load listener of the slot task factory").isSameAs(LoadListener.NONE);
    }

    @Test
    @DisplayName("The SAP-side application alone starts the generic delta scheduler when its property is on")
    void sapSideAloneStartsTheGenericDeltaScheduler() {
        assertThat(environment.getProperty(DELTA_SCHEDULER_SWITCH)).as(DELTA_SCHEDULER_SWITCH).isEqualTo("true");
        assertThat(context.getBeanNamesForType(DeltaSchedulerTasks.class)).as("generic delta scheduler beans")
                .hasSize(1);
        assertThat(context.getBean(DeltaSchedulerTasks.class).task(SAMPLE_TABLE))
                .as("delta task of the sample table").isPresent();
    }

    private void assertProbe(String path, Set<String> expectedComponents) throws Exception {
        MvcResult result = mvc.perform(get(path)).andReturn();
        String content = result.getResponse().getContentAsString(StandardCharsets.UTF_8);
        JsonNode body = new ObjectMapper().readTree(content);

        assertThat(result.getResponse().getStatus()).as("HTTP status of %s: %s", path, content).isEqualTo(200);
        assertThat(body.path("status").asText()).as("status of %s: %s", path, content).isEqualTo("UP");
        Set<String> components = new HashSet<>();
        body.path("components").fieldNames().forEachRemaining(components::add);
        assertThat(components).as("components of %s: %s", path, content).isEqualTo(expectedComponents);
    }
}
