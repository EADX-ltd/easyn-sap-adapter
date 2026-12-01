package com.eadx.bol.odptokafka.adapter.tasks.slot;

import com.eadx.bol.odptokafka.adapter.service.base.FakeOdpService;
import com.eadx.bol.odptokafka.adapter.service.base.LoadMdc;
import com.eadx.bol.odptokafka.adapter.service.base.OdpService;
import com.eadx.bol.odptokafka.adapter.service.base.OdpService.ExtractionMode;
import com.eadx.bol.odptokafka.adapter.table.TestTableCatalogs;
import com.eadx.bol.odptokafka.common.util.IdGenerator;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.slf4j.MDC;

import java.time.Clock;
import java.time.ZoneId;
import java.time.ZonedDateTime;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * The contract of {@link LoadListener} around the slot loads of {@link S4SlotTaskFactory}: one every-day entry for
 * table {@code TABA} in slot 20 goes through the factory into a {@link SlotScheduledTask} whose clock is fixed at that
 * slot's start, 10:00 Europe/Berlin, and fires once. A full load runs in that firing; a delta load is only queued as a
 * load wrapper, which the test then runs with its own locked load, as the table gate would under the table lock. SAP
 * ODP ({@link OdpService}) and the clock are replaced; the factory, the slot command, the scheduler and the load MDC
 * run for real.
 */
@DisplayName("a load listener is called around every slot load")
class LoadListenerContractTest {

    private static final ZoneId BERLIN = ZoneId.of("Europe/Berlin");
    private static final ZonedDateTime SLOT_20_START = ZonedDateTime.of(2026, 11, 23, 10, 0, 0, 0, BERLIN);
    private static final int SLOT = 20;

    private final List<String> events = new CopyOnWriteArrayList<>();
    private final List<Long> loadIdsLoaded = new CopyOnWriteArrayList<>();
    private final RecordingListener listener = new RecordingListener();
    private final FakeOdpService<String, Object, Object> service = FakeOdpService.<String, Object, Object>named("TABA")
            .withLoadBatches((mode, loadId) -> {
                events.add("load " + mode);
                loadIdsLoaded.add(loadId);
                return 5;
            })
            .withResetDelta(() -> events.add("resetDelta"));

    @Test
    @DisplayName("a full load calls loadStarting inside the MDC, then loads, then loadReturned with the rows sent")
    void fullLoadOrder() {
        fire("full");

        assertEquals(List.of("starting", "load F", "returned 5"), events, "TABA events of a full load");
        assertEquals("TABA", listener.mdcTable, "MDC table inside loadStarting");
        assertNotNull(listener.start.loadId(), "LoadStart.loadId of a full load");
        assertEquals(listener.start.loadId().toString(), listener.mdcLoadId, "MDC load id inside loadStarting");
        assertEquals(List.of(listener.start.loadId()), loadIdsLoaded, "load id the TABA full load ran under");
    }

    @Test
    @DisplayName("a full load's LoadStart carries the service, mode F, a load id, the extra words and the firing time")
    void fullLoadStart() {
        fire("full|delete");

        LoadStart start = listener.start;
        assertSame(service, start.service(), "LoadStart.service");
        assertEquals(ExtractionMode.F, start.mode(), "LoadStart.mode");
        assertNotNull(start.loadId(), "LoadStart.loadId");
        assertEquals(List.of("delete"), start.operationWords(), "LoadStart.operationWords");
        assertEquals(expectedFiringTime(), start.firingTime(), "LoadStart.firingTime");
    }

    @Test
    @DisplayName("a word the listener registers parses and LoadStart carries it")
    void registeredWordReachesLoadStart() {
        listener.words = Set.of("archive");

        fire("full|archive");

        assertEquals(List.of("archive"), listener.start.operationWords(), "LoadStart.operationWords");
    }

    @Test
    @DisplayName("the listener that does nothing registers no word")
    void noneRegistersNoWord() {
        assertEquals(Set.of(), LoadListener.NONE.operationWords(), "LoadListener.NONE.operationWords");
    }

    @Test
    @DisplayName("a delta load calls loadStarting inside the queued wrapper before the delta reset")
    void deltaLoadOrder() {
        fire("delta");
        assertEquals(List.of(), events, "TABA events after the firing that only queues the delta load");

        long rows = runQueuedWrapper(mode -> {
            events.add("load " + mode);
            return 7;
        });

        assertEquals(List.of("starting", "resetDelta", "load D", "returned 7"), events, "TABA events of a delta load");
        assertEquals(7, rows, "rows the TABA wrapper returns");
    }

    @Test
    @DisplayName("a delta load's LoadStart has mode D, no load id and no extra words")
    void deltaLoadStart() {
        fire("delta");
        runQueuedWrapper(mode -> 7);

        LoadStart start = listener.start;
        assertSame(service, start.service(), "LoadStart.service");
        assertEquals(ExtractionMode.D, start.mode(), "LoadStart.mode");
        assertNull(start.loadId(), "LoadStart.loadId");
        assertEquals(List.of(), start.operationWords(), "LoadStart.operationWords");
        assertEquals(expectedFiringTime(), start.firingTime(), "LoadStart.firingTime");
    }

    @Test
    @DisplayName("a throw from loadStarting aborts a full load")
    void throwAbortsFullLoad() {
        listener.toThrow = new IllegalStateException("listener refused");

        fire("full");

        assertEquals(List.of("starting"), events, "TABA events of a full load whose listener throws");
    }

    @Test
    @DisplayName("a throw from loadStarting aborts a delta load and leaves the wrapper")
    void throwAbortsDeltaLoad() {
        IllegalStateException refusal = new IllegalStateException("listener refused");
        listener.toThrow = refusal;
        fire("delta");

        IllegalStateException thrown = assertThrows(IllegalStateException.class, () -> runQueuedWrapper(mode -> {
            events.add("load " + mode);
            return 7;
        }));

        assertSame(refusal, thrown, "exception leaving the TABA wrapper");
        assertEquals(List.of("starting"), events, "TABA events of a delta load whose listener throws");
    }

    @Test
    @DisplayName("a failing full load reaches loadFailed")
    void failingFullLoad() {
        service.withLoadBatches((mode, loadId) -> {
            throw new IllegalStateException("load broke");
        });

        fire("full");

        assertEquals(List.of("starting", "failed load broke"), events, "TABA events of a failing full load");
    }

    @Test
    @DisplayName("a failing delta load reaches loadFailed and the failure is rethrown")
    void failingDeltaLoad() {
        fire("delta");

        IllegalStateException thrown = assertThrows(IllegalStateException.class, () -> runQueuedWrapper(mode -> {
            throw new IllegalStateException("load broke");
        }));

        assertSame(thrown, listener.failure, "exception loadFailed got for TABA");
        assertEquals(List.of("starting", "resetDelta", "failed load broke"), events, "TABA events of a failing delta load");
    }

    /**
     * The scheduler hands each task {@code clock.millis()} of the run as its delete cutoff
     * ({@code SlotScheduledTask.runSlot}); with the clock fixed at the slot's start that is the slot start, in epoch ms.
     */
    private static long expectedFiringTime() {
        return SLOT_20_START.toInstant().toEpochMilli();
    }

    /** Registers the entry {@code TABA,20,<operations>} in a scheduler fixed at the slot's start and fires it once. */
    private void fire(String operations) {
        SlotScheduledTask scheduler = new SlotScheduledTask(true, Clock.fixed(SLOT_20_START.toInstant(), BERLIN));
        S4SlotTaskFactory factory = SlotTaskFactories.s4SlotTaskFactory(TestTableCatalogs.ofServices(List.of(service)),
                null, "TABA," + SLOT + "," + operations, List.of(), scheduler, new IdGenerator(), listener);
        factory.init();
        scheduler.execute();
    }

    private long runQueuedWrapper(OdpService.LockedLoad load) {
        assertEquals(1, service.loadWrappers().size(), "TABA load wrappers queued by the firing");
        return service.loadWrappers().get(0).execute(load);
    }

    /** Records each call into the test's event list and keeps what it saw inside {@code loadStarting}. */
    private final class RecordingListener implements LoadListener {
        private LoadStart start;
        private String mdcTable;
        private String mdcLoadId;
        private RuntimeException failure;
        private RuntimeException toThrow;
        private Set<String> words = Set.of("delete");

        @Override
        public Set<String> operationWords() {
            return words;
        }

        @Override
        public LoadObservation loadStarting(LoadStart loadStart) {
            events.add("starting");
            start = loadStart;
            mdcTable = MDC.get(LoadMdc.TABLE);
            mdcLoadId = MDC.get(LoadMdc.LOAD_ID);
            if (toThrow != null) {
                throw toThrow;
            }
            return new LoadObservation() {
                @Override
                public void loadReturned(long rowsSent) {
                    events.add("returned " + rowsSent);
                }

                @Override
                public void loadFailed(RuntimeException cause) {
                    failure = cause;
                    events.add("failed " + cause.getMessage());
                }
            };
        }
    }
}
