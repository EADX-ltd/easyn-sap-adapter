package com.eadx.bol.odptokafka.adapter.service.base;

import com.eadx.bol.odptokafka.adapter.odp.OdpDataProvider;
import com.eadx.bol.odptokafka.adapter.sample.SampleTable;
import com.sap.conn.jco.JCoException;
import com.sap.conn.jco.JCoFunction;
import com.sap.conn.jco.JCoParameterList;
import com.sap.conn.jco.JCoRepository;
import com.sap.conn.jco.JCoTable;
import org.apache.commons.lang3.exception.ExceptionUtils;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.boot.convert.ApplicationConversionService;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * Pins that {@code sap.package-size-bytes} is parsed once when Spring builds an ODP service: a value that is not an
 * integer stops start-up with the property key in the failure, a valid value starts the context and reaches
 * {@code I_MAXPACKAGESIZE} of {@code RODPS_REPL_ODP_OPEN}, captured at the SAP boundary ({@link OdpDataProvider}).
 */
class PackageSizeSettingTest {

    private static final String KEY = "sap.package-size-bytes";

    private final OdpDataProvider provider = mock(OdpDataProvider.class);
    private final JCoParameterList openImports = mock(JCoParameterList.class);

    private final ApplicationContextRunner runner = new ApplicationContextRunner()
            .withInitializer(context -> context.getBeanFactory()
                    .setConversionService(ApplicationConversionService.getSharedInstance()))
            .withBean(TestOdpService.class, () -> new TestOdpService(provider))
            .withPropertyValues("csv.file.batch.size=1", "jco.client.client=000", "kafka.producer.batch.size=500",
                    "odp.load.lock-wait=PT30M", "odp.connection.wait.ms=120000");

    @Test
    @DisplayName("sap.package-size-bytes=abc fails start-up naming the property")
    void nonIntegerPackageSize_shouldFailStartupNamingKey() {
        runner.withPropertyValues(KEY + "=abc")
                .run(context -> {
                    assertThat(context).hasFailed();
                    assertThat(ExceptionUtils.getThrowableList(context.getStartupFailure()))
                            .anySatisfy(t -> assertThat(t.getMessage()).contains(KEY));
                });
    }

    @Test
    @DisplayName("sap.package-size-bytes=10000000 reaches I_MAXPACKAGESIZE of the ODP open")
    void integerPackageSize_reachesOdpOpen() throws JCoException {
        stubOdpOpen();
        runner.withPropertyValues(KEY + "=10000000")
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    context.getBean(TestOdpService.class).openConnection("F");
                    verify(openImports).setValue("I_MAXPACKAGESIZE", 10000000);
                });
    }

    /** SAP side of the open: the function's imports are recorded, {@code ET_RETURN} is empty, a pointer comes back. */
    private void stubOdpOpen() throws JCoException {
        JCoRepository repository = mock(JCoRepository.class);
        JCoFunction odpOpen = mock(JCoFunction.class);
        JCoParameterList exports = mock(JCoParameterList.class);
        JCoParameterList tables = mock(JCoParameterList.class);
        when(provider.getJCoRepository()).thenReturn(repository);
        when(repository.getFunction("RODPS_REPL_ODP_OPEN")).thenReturn(odpOpen);
        when(odpOpen.getImportParameterList()).thenReturn(openImports);
        when(odpOpen.getExportParameterList()).thenReturn(exports);
        when(odpOpen.getTableParameterList()).thenReturn(tables);
        when(tables.getTable("ET_RETURN")).thenReturn(mock(JCoTable.class));
        when(exports.getString("E_POINTER")).thenReturn("P1");
    }

    /** A service whose only collaborator is the SAP provider: property injection and the ODP open run. */
    static class TestOdpService extends AbstractOdpService<Object, Object, Object> {

        // no collaborators at all, for tests that stop before any of them is reached (LockWaitRequiredTest)
        TestOdpService() {
            super(new OdpServiceTable<>(null, null, null), new OdpServicePipeline<>(null, null, null),
                    new ServiceObjectMappers(null, null));
        }

        TestOdpService(OdpDataProvider provider) {
            super(new OdpServiceTable<>(SampleTable.C_SALESORGANIZATIONDEX, null, null),
                    new OdpServicePipeline<>(provider, null, null), new ServiceObjectMappers(null, null));
        }


        @Override
        public void destroy() {
            // no pointers opened
        }
    }
}
