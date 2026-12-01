package com.eadx.bol.odptokafka.adapter.tasks.slot;

import com.eadx.bol.odptokafka.adapter.service.base.OdpService;
import com.eadx.bol.odptokafka.adapter.service.base.OdpService.ExtractionMode;
import com.eadx.bol.odptokafka.adapter.table.TestTableCatalogs;
import com.eadx.bol.odptokafka.common.util.IdGenerator;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.InOrder;

import java.time.Clock;
import java.time.ZoneId;
import java.time.ZonedDateTime;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * A slot load with no listener bean: the factory keeps {@link LoadListener#NONE}, so a fired slot runs the service's
 * load and nothing tracks it. The factory is built through its constructor with the context's id generator only; SAP
 * ODP ({@link OdpService}) is a mock, the clock is fixed at the start of slot 20 (10:00 Europe/Berlin), and the factory,
 * the slot task and the scheduler run for real.
 */
@DisplayName("a slot load with the default listener loads and tracks nothing")
class DefaultListenerSlotLoadTest {

    private static final ZoneId BERLIN = ZoneId.of("Europe/Berlin");
    private static final ZonedDateTime SLOT_20_START = ZonedDateTime.of(2026, 11, 23, 10, 0, 0, 0, BERLIN);

    @Test
    @DisplayName("a full slot load with the default listener runs the service's full load under a new load id")
    void fullLoadRunsUnderNewLoadId() {
        OdpService<String, Object, Object> service = service();

        fire(service, "TABA,20,full");

        verify(service, times(1)).loadBatches(eq(ExtractionMode.F), anyLong());
        verify(service, never()).addLoadWrapper(any());
    }

    @Test
    @DisplayName("a delta slot load with the default listener resets the delta and loads through the handle")
    void deltaLoadResetsThenLoadsThroughHandle() {
        OdpService<String, Object, Object> service = service();

        fire(service, "TABA,20,delta");

        @SuppressWarnings("unchecked")
        ArgumentCaptor<OdpService.OdpLoadWrapper<String, Object, Object>> wrapper =
                ArgumentCaptor.forClass(OdpService.OdpLoadWrapper.class);
        verify(service, times(1)).addLoadWrapper(wrapper.capture());
        verify(service, never()).resetDelta();

        OdpService.LockedLoad load = mock(OdpService.LockedLoad.class);
        when(load.load(ExtractionMode.D)).thenReturn(7L);
        long rows = wrapper.getValue().execute(load);

        InOrder order = inOrder(service, load);
        order.verify(service).resetDelta();
        order.verify(load).load(ExtractionMode.D);
        assertEquals(7L, rows, "TABA rows the queued delta wrapper returns");
    }

    @SuppressWarnings("unchecked")
    private static OdpService<String, Object, Object> service() {
        OdpService<String, Object, Object> service = mock(OdpService.class);
        when(service.getSapTableName()).thenReturn("TABA");
        when(service.getTableName()).thenReturn("TABA");
        return service;
    }

    /** Registers the every-day entry in a scheduler fixed at the start of slot 20 and fires it once. */
    private static void fire(OdpService<String, Object, Object> service, String everydayListText) {
        SlotScheduledTask scheduler = new SlotScheduledTask(true, Clock.fixed(SLOT_20_START.toInstant(), BERLIN));
        S4SlotTaskFactory factory = SlotTaskFactories.s4SlotTaskFactory(TestTableCatalogs.ofServices(List.of(service)),
                null, everydayListText, List.of(), scheduler, new IdGenerator());
        factory.init();
        scheduler.execute();
    }
}
