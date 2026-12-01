package com.eadx.bol.odptokafka.app.controller;

import com.eadx.bol.odptokafka.common.configuration.BasicAuthRestConfig;
import com.eadx.bol.odptokafka.common.configuration.CommonComponentsConfig;
import com.eadx.bol.odptokafka.adapter.kafka.producer.base.KafkaProducer;
import com.eadx.bol.odptokafka.adapter.odp.OdpConnector;
import com.eadx.bol.odptokafka.adapter.odp.OdpViewXsd;
import com.eadx.bol.odptokafka.adapter.common.ViewAware;
import com.eadx.bol.odptokafka.adapter.service.base.OdpService;
import com.eadx.bol.odptokafka.adapter.sample.SampleTable;
import com.eadx.bol.odptokafka.adapter.table.TableCatalog;
import com.eadx.bol.odptokafka.adapter.table.TableDefinition;
import com.eadx.bol.odptokafka.app.csv.CsvProcessor;
import com.eadx.bol.odptokafka.app.error.http.ControllerExceptionHandler;
import com.eadx.bol.odptokafka.app.service.MaintenanceOdpService;
import org.junit.jupiter.api.BeforeEach;
import org.mockito.Mockito;
import org.springframework.beans.factory.ListableBeanFactory;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.WebMvcTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.boot.test.mock.mockito.MockBean;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Import;
import org.springframework.http.HttpHeaders;
import org.springframework.test.context.ContextConfiguration;
import org.springframework.test.context.TestPropertySource;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.request.MockHttpServletRequestBuilder;

import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Base64;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static org.mockito.Mockito.when;

/**
 * The web slice of the application: the four controllers, the error handler, the CSV processor
 * and the security chain of bol-common run for real; the services behind the controllers are
 * doubles. No SAP and no broker. All doubles live here, so every subclass shares one context.
 */
@WebMvcTest
@ContextConfiguration(classes = {RestSliceTest.Wiring.class, CommonComponentsConfig.class})
@TestPropertySource(properties = {
        "s4.scheduler.enabled=true",
        "odp.services.enabled=true",
        "csv.file.batch.size=" + RestSliceTest.CSV_BATCH_SIZE,
        "application.basic.auth.username=" + RestSliceTest.USER,
        "application.basic.auth.password=" + RestSliceTest.PASSWORD,
        "application.basic.auth.read.username=" + RestSliceTest.READER,
        "application.basic.auth.read.password=" + RestSliceTest.READER_PASSWORD})
abstract class RestSliceTest {

    /** The operator credential: every route. */
    static final String USER = "rest-test-user";
    static final String PASSWORD = "rest-test-password";
    /** The read credential: GET routes only. */
    static final String READER = "rest-test-reader";
    static final String READER_PASSWORD = "rest-test-reader-password";
    /** The header a cross-site form cannot set; the value is free, browsers' libraries send this one. */
    static final String MARKER_HEADER = "X-Requested-With";
    static final String MARKER_VALUE = "XMLHttpRequest";
    /** Rows the CSV import parses and sends at a time in the slice. */
    static final int CSV_BATCH_SIZE = 2;

    /** The sample table of bol-adapter ({@code SampleTable}): its SAP view carries the table's name. */
    static final String SAMPLE = "C_SALESORGANIZATIONDEX";
    static final String SAMPLE_VIEW = "C_SALESORGANIZATIONDEX";
    /** The second served table, a test-only definition ({@link RouteTestTables#SECOND}). */
    static final String SECOND = "ZROUTE_SECOND";
    static final String SECOND_VIEW = "ZROUTE_SECOND$E";
    /** A producer-only test table with SAP date and integer fields ({@link RouteTestTables#DATED}). */
    static final String DATED = "ZROUTE_DATED";
    /** A producer-only test table with one SAP flag ({@link RouteTestTables#FLAGGED}). */
    static final String FLAGGED = "ZROUTE_FLAGGED";
    /**
     * The tables the slice's catalog lists: one per producer double, each carrying its definition; the sample and
     * the test-only tables. The routes over every table (the table names, the XSD zip, the creation of every view)
     * answer these.
     */
    static final List<String> CATALOGUED_TABLES = List.of(SAMPLE, SECOND, DATED, FLAGGED);

    // @TestConfiguration, not @Configuration: the application's component scan of the runtime package must not pick
    // the slice's doubles up in the whole-application tests
    @TestConfiguration
    @Import({MaintenanceController.class, OperationController.class, SapViewController.class,
            SapMetadataController.class, FullLoadController.class, RecordController.class, CsvController.class,
            ControllerExceptionHandler.class, CsvProcessor.class,
            BasicAuthRestConfig.class, FullLoadExecutor.class, OperationExecutor.class, MaintenanceOdpService.class,
            DeprecationHeaderConfig.class, ProblemResponseOpenApiConfig.class})
    static class Wiring {

        /**
         * The real catalog over the slice's per-table beans. A double has no table name when the context starts,
         * so each one is first given the table its bean name starts with ({@code zroute_secondOdpService} serves
         * ZROUTE_SECOND),
         * unless a real bean of the same role serves that table; such a shadowed double is catalogued under its own
         * bean name, which no request names. A producer double also answers the definition of its table,
         * so the catalog lists the definitions of the slice's producer doubles.
         */
        @Bean
        TableCatalog tableCatalog(ListableBeanFactory beans, ObjectProvider<OdpService<String, ?, ?>> services,
                                  ObjectProvider<KafkaProducer<String, ?, ?>> producers) {
            nameTheDoubles(beans, OdpService.class, "OdpService");
            nameTheDoubles(beans, KafkaProducer.class, "KafkaProducer");
            return new TableCatalog(services, producers);
        }

        private static void nameTheDoubles(ListableBeanFactory beans, Class<? extends ViewAware> role, String suffix) {
            Map<String, ? extends ViewAware> all = beans.getBeansOfType(role);
            Set<String> served = all.values().stream()
                    .filter(bean -> !Mockito.mockingDetails(bean).isMock())
                    .map(bean -> TableCatalog.normalise(bean.getSapTableName()))
                    .collect(Collectors.toSet());
            all.forEach((name, bean) -> {
                if (Mockito.mockingDetails(bean).isMock() && name.endsWith(suffix)) {
                    String table = name.substring(0, name.length() - suffix.length()).toUpperCase(Locale.ROOT);
                    when(bean.getSapTableName()).thenReturn(served.contains(table) ? name : table);
                    if (bean instanceof KafkaProducer<?, ?, ?> producer && !served.contains(table)) {
                        when(producer.getDefinition()).thenReturn(definitionOf(table));
                    }
                }
            });
        }
    }

    @Autowired
    protected MockMvc mvc;

    @MockBean
    protected OdpConnector odpConnector;

    @MockBean
    protected OdpViewXsd odpViewXsd;

    @MockBean(name = "c_salesorganizationdexOdpService")
    protected OdpService<String, Object, Object> sampleService;

    @MockBean(name = "zroute_secondOdpService")
    protected OdpService<String, Object, Object> secondService;

    @MockBean(name = "c_salesorganizationdexKafkaProducer")
    protected KafkaProducer<String, Object, Object> sampleProducer;

    @MockBean(name = "zroute_secondKafkaProducer")
    protected KafkaProducer<String, Object, Object> secondProducer;

    @MockBean(name = "zroute_datedKafkaProducer")
    protected KafkaProducer<String, Object, Object> datedProducer;

    @MockBean(name = "zroute_flaggedKafkaProducer")
    protected KafkaProducer<String, Object, Object> flaggedProducer;

    /** Names the doubles' tables again before each test: a {@code @MockBean} drops its stubs after every test. */
    @BeforeEach
    void tablesOfTheDoubles() {
        when(sampleService.getTableName()).thenReturn(SAMPLE);
        when(secondService.getTableName()).thenReturn(SECOND);
        when(sampleProducer.getDefinition()).thenReturn(definitionOf(SAMPLE));
        when(secondProducer.getDefinition()).thenReturn(definitionOf(SECOND));
        when(datedProducer.getDefinition()).thenReturn(definitionOf(DATED));
        when(flaggedProducer.getDefinition()).thenReturn(definitionOf(FLAGGED));
    }

    /**
     * The definition of a listed table, as its real producer carries it: the sample or a test-only table;
     * {@code null} for any other name.
     */
    static TableDefinition definitionOf(String table) {
        return Stream.<TableDefinition[]>of(SampleTable.values(), RouteTestTables.values())
                .flatMap(Arrays::stream)
                .filter(definition -> definition.getTableName().equals(table))
                .findFirst()
                .orElse(null);
    }

    /**
     * Adds the operator's Basic credentials, which the slice's security chain accepts on every route, and the
     * marker header without which a state-changing request is refused.
     */
    protected static MockHttpServletRequestBuilder authorized(MockHttpServletRequestBuilder request) {
        return withBasic(request, USER, PASSWORD).header(MARKER_HEADER, MARKER_VALUE);
    }

    /**
     * Adds the read credential's Basic credentials, which the slice's security chain accepts on GET routes, and
     * the marker header, so a 403 on a state-changing route comes from the role alone.
     */
    protected static MockHttpServletRequestBuilder asReader(MockHttpServletRequestBuilder request) {
        return withBasic(request, READER, READER_PASSWORD).header(MARKER_HEADER, MARKER_VALUE);
    }

    /** Adds the given Basic credentials and nothing else. */
    protected static MockHttpServletRequestBuilder withBasic(MockHttpServletRequestBuilder request,
                                                           String user, String password) {
        String token = Base64.getEncoder()
                .encodeToString((user + ":" + password).getBytes(StandardCharsets.UTF_8));
        return request.header(HttpHeaders.AUTHORIZATION, "Basic " + token);
    }
}
