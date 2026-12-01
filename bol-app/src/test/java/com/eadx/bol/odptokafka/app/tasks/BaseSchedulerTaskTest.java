package com.eadx.bol.odptokafka.app.tasks;

import com.eadx.bol.odptokafka.adapter.odp.OdpConnector;
import com.eadx.bol.odptokafka.adapter.odp.OdpDataProvider;
import com.eadx.bol.odptokafka.adapter.service.base.OdpService;
import com.eadx.bol.odptokafka.adapter.tasks.base.BaseSchedulerTask;
import com.eadx.bol.odptokafka.app.replay.FixtureTable;
import com.eadx.bol.odptokafka.app.replay.NativeJcoLibrary;
import com.eadx.bol.odptokafka.app.replay.OdpReplayRig;
import com.eadx.bol.odptokafka.app.replay.SampleRecording;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;

import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;

/**
 * Each table's scheduler task runs a delta load of its own table. Each table is a real service of the sample table
 * ({@link OdpReplayRig}, {@link SampleRecording}) over the replay of its recorded delta load; two tables are two
 * independent services of it. The SAP connector and the Kafka template are the boundaries replaced, and the service
 * gets no other collaborator (a delta load reaches none). The task has no retry of its own: a table whose load
 * failed loads again at its next run.
 */
@ExtendWith(NativeJcoLibrary.class)
class BaseSchedulerTaskTest {

    /** A per-table task: it only passes its table's load service and configuration on. */
    static final class DeltaTask extends BaseSchedulerTask<Object, Object, Object> {
        DeltaTask(OdpService<Object, Object, Object> service, boolean enabled, List<String> fullLoadList) {
            super(service, enabled, fullLoadList);
        }
    }

    /** A replayed table whose replay the test renews between ticks; while {@code failing} every SAP call fails. */
    private static final class Table {
        private final AtomicReference<OdpDataProvider> current = new AtomicReference<>();
        private final FixtureTable fixture;
        private volatile boolean failing;

        Table(Path recording, String name, OdpReplayRig.Ports ports) throws Exception {
            fixture = FixtureTable.tickDeltaLoad(recording, name, ports, replay -> FixtureTable.beforeEachCall(
                    FixtureTable.switchable(current), () -> {
                        if (failing) {
                            throw new IllegalStateException("load of " + name + " failed");
                        }
                    }));
            current.set(fixture.tickDeltaReplay());
        }

        String name() {
            return fixture.name();
        }

        /** The records the table's producer sent so far. */
        long sent() {
            return fixture.template().sent.size();
        }

        /** The next load succeeds and replays the recorded delta load afresh. */
        void recover() throws Exception {
            failing = false;
            current.set(fixture.tickDeltaReplay());
        }

        @SuppressWarnings("unchecked")
        OdpService<Object, Object, Object> service() {
            return (OdpService<Object, Object, Object>) (OdpService<?, ?, ?>) fixture.service();
        }
    }

    private OdpReplayRig.Ports ports;

    @BeforeEach
    void ports() {
        OdpConnector connector = mock();
        ports = OdpReplayRig.Ports.connector(connector);
    }

    /** A replay of the sample table's recorded delta load; each call builds an independent service of the table. */
    private Table table() throws Exception {
        Table table = new Table(SampleRecording.dir(), SampleRecording.TABLE, ports);
        assertThat(table.fixture.rows()).as("rows of the sample recording's delta load").isPositive();
        return table;
    }

    private static DeltaTask task(Table table, List<String> fullLoadList, boolean enabled) {
        return new DeltaTask(table.service(), enabled, fullLoadList);
    }

    @Test
    @DisplayName("L5-06 each table's task runs a delta load of its own table")
    void eachTableRunsItsDeltaLoad() throws Exception {
        Table a = table();
        Table b = table();

        task(a, List.of(""), true).getDelta();
        task(b, List.of(""), true).getDelta();

        assertThat(a.sent()).as("records sent for " + a.name()).isEqualTo(a.fixture.rows());
        assertThat(b.sent()).as("records sent for " + b.name()).isEqualTo(b.fixture.rows());
    }

    @Test
    @DisplayName("L5-06 a failing table does not stop the other tables")
    void failingTableDoesNotStopOthers() throws Exception {
        Table a = table();
        Table b = table();
        a.failing = true;

        assertThatCode(() -> task(a, List.of(""), true).getDelta()).doesNotThrowAnyException();
        task(b, List.of(""), true).getDelta();

        assertThat(a.sent()).as("records sent for " + a.name()).isZero();
        assertThat(b.sent()).as("records sent for " + b.name()).isEqualTo(b.fixture.rows());
    }

    @Test
    @DisplayName("L5-06 a table whose load failed loads again at its next run")
    void failedTableLoadsAtNextRun() throws Exception {
        Table a = table();
        a.failing = true;
        DeltaTask task = task(a, List.of(""), true);

        task.getDelta();
        assertThat(a.sent()).as("records sent for " + a.name() + " by the failed run").isZero();
        a.recover();
        task.getDelta();

        assertThat(a.sent()).as("records sent for " + a.name() + " by the next run").isEqualTo(a.fixture.rows());
    }

    @Test
    @DisplayName("L5-06 with schedulers disabled no table loads")
    void disabledSchedulersLoadNothing() throws Exception {
        Table a = table();
        Table b = table();

        task(a, List.of(""), false).getDelta();
        task(b, List.of(""), false).getDelta();

        assertThat(a.sent()).as("records sent for " + a.name()).isZero();
        assertThat(b.sent()).as("records sent for " + b.name()).isZero();
    }

    @Test
    @DisplayName("a task without a load service is rejected naming the parameter")
    void taskWithoutServiceIsRejected() {
        assertThatThrownBy(() -> new DeltaTask(null, true, List.of()))
                .isInstanceOf(NullPointerException.class)
                .hasMessage("service");
    }

    @Test
    @SuppressWarnings("unchecked")
    @DisplayName("a task without a full-load list is rejected naming the parameter")
    void taskWithoutFullLoadListIsRejected() {
        OdpService<Object, Object, Object> service = mock(OdpService.class);

        assertThatThrownBy(() -> new DeltaTask(service, true, null))
                .isInstanceOf(NullPointerException.class)
                .hasMessage("fullLoadViewsList");
    }
}
