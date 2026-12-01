package com.eadx.bol.odptokafka.adapter.tasks.slot;

import com.eadx.bol.odptokafka.common.util.IdGenerator;
import com.eadx.bol.odptokafka.adapter.service.base.FakeOdpService;
import com.eadx.bol.odptokafka.adapter.service.base.OdpService;
import com.eadx.bol.odptokafka.adapter.table.TestTableCatalogs;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.time.Clock;
import java.time.LocalTime;
import java.time.ZoneId;
import java.time.ZonedDateTime;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
/**
 * Joins the task-list parser to the scheduler's slot numbering: one every-day entry {@code TABA,<slot>,delta} goes
 * through {@link S4SlotTaskFactory} into a {@link SlotScheduledTask} whose clock is fixed, and its delta command runs
 * only in the half hour its slot names (slot = hour * 2 + minute / 30, Europe/Berlin): 00:10 is slot 0, 23:40 is
 * slot 47. Each run builds a fresh service double, factory and scheduler, so the scheduler runs only the current slot.
 * The clock and SAP ODP ({@link OdpService}) are replaced and no load listener is set; the factory, the slot task and
 * the scheduler run for real.
 */
@DisplayName("configured slot entries run in the scheduler's slot numbering")
class SlotEntrySchedulingTest {

    private static final ZoneId BERLIN = ZoneId.of("Europe/Berlin");

    @ParameterizedTest(name = "entry in slot {0} runs at {1} and not at {2}")
    @CsvSource({"0, 00:10, 23:40", "47, 23:40, 00:10"})
    void entryRunsInItsSlotOnly(int slot, LocalTime runsAt, LocalTime idleAt) {
        FakeOdpService<String, Object, Object> runningService = runEntryAt(slot, runsAt);
        assertEquals(1, runningService.loadWrappers().size(), "TABA load wrappers added in its slot");

        FakeOdpService<String, Object, Object> idleService = runEntryAt(slot, idleAt);
        assertEquals(0, idleService.loadWrappers().size(), "TABA load wrappers added outside its slot");
    }

    /** Registers the entry {@code TABA,<slot>,delta} in a scheduler fixed at {@code time} and fires it once. */
    private static FakeOdpService<String, Object, Object> runEntryAt(int slot, LocalTime time) {
        FakeOdpService<String, Object, Object> service = FakeOdpService.named("TABA");

        Clock clock = Clock.fixed(ZonedDateTime.of(2026, 11, 23, time.getHour(), time.getMinute(), 0, 0, BERLIN)
                .toInstant(), BERLIN);
        SlotScheduledTask scheduler = new SlotScheduledTask(true, clock);

        S4SlotTaskFactory factory = SlotTaskFactories.s4SlotTaskFactory(TestTableCatalogs.ofServices(List.of(service)), null, "TABA," + slot + ",delta", List.of(),
                scheduler, new IdGenerator());
        factory.init();

        scheduler.execute();
        return service;
    }
}
