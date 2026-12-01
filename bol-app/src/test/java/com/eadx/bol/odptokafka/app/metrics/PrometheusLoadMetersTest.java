package com.eadx.bol.odptokafka.app.metrics;

import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import com.eadx.bol.odptokafka.common.security.basic.BasicWebSecurityConfigurerAdapter;
import com.eadx.bol.odptokafka.adapter.service.base.OdpService;
import com.eadx.bol.odptokafka.app.replay.NativeJcoLibrary;
import com.eadx.bol.odptokafka.app.replay.OdpCallRecords;
import com.eadx.bol.odptokafka.app.replay.OdpReplayRig;
import com.eadx.bol.odptokafka.app.replay.ReplayOdpDataProvider;
import com.eadx.bol.odptokafka.app.replay.SampleRecording;
import jakarta.servlet.Filter;
import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.List;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.SpringBootConfiguration;
import org.springframework.boot.actuate.autoconfigure.endpoint.EndpointAutoConfiguration;
import org.springframework.boot.actuate.autoconfigure.endpoint.web.WebEndpointAutoConfiguration;
import org.springframework.boot.actuate.autoconfigure.metrics.CompositeMeterRegistryAutoConfiguration;
import org.springframework.boot.actuate.autoconfigure.metrics.MetricsAutoConfiguration;
import org.springframework.boot.actuate.autoconfigure.metrics.export.prometheus.PrometheusMetricsExportAutoConfiguration;
import org.springframework.boot.actuate.autoconfigure.web.server.ManagementContextAutoConfiguration;
import org.springframework.boot.actuate.autoconfigure.web.servlet.ServletManagementContextAutoConfiguration;
import org.springframework.boot.autoconfigure.ImportAutoConfiguration;
import org.springframework.boot.autoconfigure.context.PropertyPlaceholderAutoConfiguration;
import org.springframework.boot.autoconfigure.http.HttpMessageConvertersAutoConfiguration;
import org.springframework.boot.autoconfigure.jackson.JacksonAutoConfiguration;
import org.springframework.boot.autoconfigure.web.servlet.DispatcherServletAutoConfiguration;
import org.springframework.boot.autoconfigure.web.servlet.WebMvcAutoConfiguration;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.http.HttpHeaders;
import org.springframework.test.context.TestPropertySource;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;
import org.springframework.web.context.WebApplicationContext;

/**
 * The load meters reach the operator's scrape. A Spring slice serves {@code /actuator/prometheus}
 * with the actuator, metrics, Prometheus export and basic-auth security that {@code ActuatorExposureTest} (bol-common)
 * lists, configured by the product's {@code common.properties}; the Prometheus registry sees the meters through
 * Micrometer's global registry. The load is a Replay full load of the sample table: SAP replaced by the sample recording's
 * calls, Kafka by the collecting template.
 */
@ExtendWith(NativeJcoLibrary.class)
@SpringBootTest(classes = PrometheusLoadMetersTest.App.class, webEnvironment = SpringBootTest.WebEnvironment.MOCK)
@TestPropertySource(locations = "classpath:common.properties", properties = {
        "application.basic.auth.username=probe-user",
        "application.basic.auth.password=probe-pass",
        "application.basic.auth.read.username=probe-reader",
        "application.basic.auth.read.password=probe-read-pass"})
class PrometheusLoadMetersTest {

    private static final String TABLE = SampleRecording.TABLE;
    private static final String PROBE_CREDENTIALS = "probe-user:probe-pass";

    @SpringBootConfiguration
    @Import(BasicWebSecurityConfigurerAdapter.class)
    @ImportAutoConfiguration({
            PropertyPlaceholderAutoConfiguration.class,
            JacksonAutoConfiguration.class,
            HttpMessageConvertersAutoConfiguration.class,
            DispatcherServletAutoConfiguration.class,
            WebMvcAutoConfiguration.class,
            EndpointAutoConfiguration.class,
            WebEndpointAutoConfiguration.class,
            ManagementContextAutoConfiguration.class,
            ServletManagementContextAutoConfiguration.class,
            MetricsAutoConfiguration.class,
            CompositeMeterRegistryAutoConfiguration.class,
            PrometheusMetricsExportAutoConfiguration.class})
    static class App {
    }

    @Autowired
    private WebApplicationContext ctx;

    private MockMvc mvc;

    @BeforeEach
    void setUp() {
        mvc = MockMvcBuilders.webAppContextSetup(ctx)
                .addFilters(ctx.getBean("springSecurityFilterChain", Filter.class))
                .build();
    }

    @Test
    @DisplayName("an authenticated Prometheus scrape after a load lists bol_load_rows_total with the table tag")
    void scrapeAfterLoadListsLoadRowsWithTableTag() throws Exception {
        List<OdpCallRecords.Call> calls = SampleRecording.calls().stream()
                .filter(c -> !c.function().equals("RODPS_REPL_ODP_RESET")).toList();
        ReplayOdpDataProvider replay = new ReplayOdpDataProvider(calls);
        replay.setAllowedModeOverride("F");
        OdpReplayRig rig = OdpReplayRig.of(TABLE, replay.provider(), OdpReplayRig.recordedPackageSize(calls));
        rig.service().loadBatches(OdpService.ExtractionMode.F);

        String body = mvc.perform(get("/actuator/prometheus")
                        .header(HttpHeaders.AUTHORIZATION, basic(PROBE_CREDENTIALS)))
                .andExpect(status().isOk())
                .andReturn().getResponse().getContentAsString(StandardCharsets.UTF_8);

        assertTrue(body.lines().anyMatch(l -> l.startsWith("bol_load_rows_total{") && l.contains("table=\"" + TABLE + "\"")),
                "scrape lists no bol_load_rows_total line with table=\"" + TABLE + "\"");
    }

    private static String basic(String userAndPassword) {
        return "Basic " + Base64.getEncoder().encodeToString(userAndPassword.getBytes(StandardCharsets.UTF_8));
    }
}
