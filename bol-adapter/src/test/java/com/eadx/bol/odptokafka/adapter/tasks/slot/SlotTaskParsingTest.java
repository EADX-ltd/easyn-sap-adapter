package com.eadx.bol.odptokafka.adapter.tasks.slot;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import com.eadx.bol.odptokafka.adapter.tasks.SchedulersProperties;
import com.eadx.bol.odptokafka.common.util.IdGenerator;
import com.eadx.bol.odptokafka.common.exception.BolRuntimeException;
import com.eadx.bol.odptokafka.adapter.service.base.FakeOdpService;
import com.eadx.bol.odptokafka.adapter.service.base.OdpService;
import com.eadx.bol.odptokafka.adapter.table.TestTableCatalogs;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.slf4j.LoggerFactory;

import java.time.DayOfWeek;
import java.util.List;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Slot-list parsing of {@link S4SlotTaskFactory}: entries split by {@code ;}, components by {@code ,} as
 * {@code tables,slots,operations}, sub-components by {@code |}. One task per table and slot.
 * <p>
 * Every entry of both lists is validated on its own: the shape {@code tables,slots,operations}, each slot a number
 * in 0..{@value S4SlotTaskFactory#MAX_SLOT}, each table known to a service, and no {@code delta} for a table in the
 * full-load view list ({@code S4_FULL_LOAD_VIEW_LIST}): an entry with {@code delta} for such a table is a bad entry.
 * Any bad entry makes {@code init()} throw one {@link BolRuntimeException} that names every bad entry of both lists,
 * and no task is registered and no table recorded, so startup fails. The other operation check ({@code delta}
 * together with {@code full}) runs only when a task executes, so it is not a parsing rule and not tested here.
 */
class SlotTaskParsingTest {

    private List<OdpService<String, ?, ?>> services;
    private List<String> fullLoadViews = List.of();

    @BeforeEach
    void services() {
        services = List.of(serviceFor("TABA"), serviceFor("TABB"));
    }

    private static OdpService<String, ?, ?> serviceFor(String table) {
        return FakeOdpService.named(table);
    }

    private List<SlotTask> parse(String weekDayList, String everyDayList) {
        SlotScheduledTask scheduledTask = new SlotScheduledTask(new SchedulersProperties(true));
        S4SlotTaskFactory factory = SlotTaskFactories.s4SlotTaskFactory(TestTableCatalogs.ofServices(services), weekDayList, everyDayList, fullLoadViews, scheduledTask,
                new IdGenerator(), SlotTaskFactories.DELETE_WORD);
        assertDoesNotThrow(factory::init);
        return scheduledTask.getTaskList();
    }

    /** Builds the factory, expects {@code init()} to fail with no task registered and returns the failure message. */
    private String badEntries(String weekDayList, String everyDayList) {
        return badEntriesWith(SlotTaskFactories.DELETE_WORD, weekDayList, everyDayList);
    }

    /**
     * Builds the factory with the given load listener, expects {@code init()} to fail with no task registered and
     * returns the failure message.
     */
    private String badEntriesWith(LoadListener loadListener, String weekDayList, String everyDayList) {
        SlotScheduledTask scheduledTask = new SlotScheduledTask(new SchedulersProperties(true));
        S4SlotTaskFactory factory = SlotTaskFactories.s4SlotTaskFactory(TestTableCatalogs.ofServices(services), weekDayList, everyDayList, fullLoadViews, scheduledTask,
                new IdGenerator(), loadListener);
        BolRuntimeException e = assertThrows(BolRuntimeException.class, factory::init);
        assertTrue(scheduledTask.getTaskList().isEmpty(), "a failed startup registers no task");
        return e.getMessage();
    }

    private static void assertContains(String message, String expected) {
        assertTrue(message.contains(expected), () -> "failure names: " + expected + "; was: " + message);
    }

    private static void assertNotContains(String message, String unexpected) {
        assertFalse(message.contains(unexpected), () -> "failure does not name: " + unexpected + "; was: " + message);
    }

    private static List<Integer> slots(List<SlotTask> tasks) {
        return tasks.stream().map(SlotTask::getSlotNumber).toList();
    }

    private static List<TaskList> taskLists(List<SlotTask> tasks) {
        return tasks.stream().map(SlotTask::getTaskList).toList();
    }

    private static List<Boolean> oneTime(List<SlotTask> tasks) {
        return tasks.stream().map(SlotTask::getOneTime).toList();
    }

    @Test
    @DisplayName("L1-16 weekday list gives weekday-only tasks per table and slot")
    void weekdayList() {
        List<SlotTask> tasks = parse("TABA|TABB,1|25,delta", "");

        assertEquals(List.of(1, 25, 1, 25), slots(tasks), "two tables x two slots, table by table");
        assertEquals(List.of(TaskList.WEEKDAY, TaskList.WEEKDAY, TaskList.WEEKDAY, TaskList.WEEKDAY), taskLists(tasks));
        assertEquals(List.of(false, false, false, false), oneTime(tasks));
    }

    @Test
    @DisplayName("L1-16 every-day list gives tasks that run every day")
    void everyDayList() {
        List<SlotTask> tasks = parse(null, " TABA,0,full ; ; TABB,47,delta|delete ");

        assertEquals(List.of(0, 47), slots(tasks));
        assertEquals(List.of(TaskList.EVERYDAY, TaskList.EVERYDAY), taskLists(tasks));
        assertEquals(List.of(false, false), oneTime(tasks));
    }

    @Test
    @DisplayName("L1-16 weekday and every-day lists both register their tasks")
    void bothLists() {
        List<SlotTask> tasks = parse("TABA,2,delta", "TABB,7,full");

        assertEquals(List.of(2, 7), slots(tasks));
        assertEquals(List.of(TaskList.WEEKDAY, TaskList.EVERYDAY), taskLists(tasks));
    }

    @Test
    @DisplayName("L1-16 blank lists give no task")
    void blankLists() {
        assertTrue(parse(null, null).isEmpty());
        assertTrue(parse("", "   ").isEmpty());
        assertTrue(parse(" ; ;", ";").isEmpty());
    }

    @Test
    @DisplayName("L1-16 an empty weekday list warns naming S4_TASK_LIST_WEEKDAY")
    void emptyWeekdayListWarnsByEnvVar() {
        Logger factoryLogger = (Logger) LoggerFactory.getLogger(S4SlotTaskFactory.class);
        ListAppender<ILoggingEvent> appender = new ListAppender<>();
        appender.start();
        factoryLogger.addAppender(appender);
        try {
            parse("", "TABA,0,full");
        } finally {
            factoryLogger.detachAppender(appender);
        }

        List<String> warnings = appender.list.stream()
                .filter(event -> event.getLevel() == Level.WARN)
                .map(ILoggingEvent::getFormattedMessage)
                .toList();
        assertEquals(1, warnings.size(), () -> "one warning; was: " + warnings);
        assertContains(warnings.get(0), "S4_TASK_LIST_WEEKDAY");
        assertNotContains(warnings.get(0), "weekDayTaskList");
    }

    @Test
    @DisplayName("L1-16 entry with a missing component fails startup naming it")
    void missingComponent() {
        assertContains(badEntries("TABA,1", "TABB,5,delta"),
                "S4_TASK_LIST_WEEKDAY entry 'TABA,1': expected tables,slots,operations");
        assertContains(badEntries("", "TABA,,delta"), "expected tables,slots,operations");
        assertContains(badEntries("", "TABA,1,delta,extra"), "expected tables,slots,operations");
    }

    @Test
    @DisplayName("L1-16 non-numeric slot fails startup naming it")
    void nonNumericSlot() {
        assertContains(badEntries("TABA,x,delta", ""), "entry 'TABA,x,delta': slot 'x' is not a number");
        assertContains(badEntries("", "TABA,1|x,delta"), "entry 'TABA,1|x,delta': slot 'x' is not a number");
    }

    @Test
    @DisplayName("L1-16 unknown table fails startup naming it")
    void unknownTable() {
        assertContains(badEntries("TABZ,1,delta", ""), "S4_TASK_LIST_WEEKDAY entry 'TABZ,1,delta': unknown table TABZ");
    }

    @Test
    @DisplayName("L1-16 a lower-case or blank-padded table in the task list names the known table")
    void tableNameInAnySpelling() {
        List<SlotTask> tasks = parse("taba| TabB$ ,1,delta", "");

        assertEquals(List.of(1, 1), slots(tasks), "both spellings name a known table, one task each");
    }

    @Test
    @DisplayName("L1-16 a malformed entry fails startup and its list registers no task")
    void malformedEntryFailsStartup() {
        String message = badEntries("TABA,1,delta;TABB,x,delta;TABB,2,delta", "");

        assertContains(message, "'TABB,x,delta'");
        assertNotContains(message, "'TABA,1,delta'");
        assertNotContains(message, "'TABB,2,delta'");
    }

    @Test
    @DisplayName("a bad third entry of twenty fails startup naming that entry")
    void badThirdOfTwentyFailsStartup() {
        String everyDayList = IntStream.rangeClosed(1, 20)
                .mapToObj(i -> i == 3 ? "TABA,3" : i % 2 != 0 ? "TABA," + i + ",delta" : "TABB," + i + ",full")
                .collect(Collectors.joining(";"));

        assertEquals("Bad S4 slot list entries: S4_TASK_LIST_EVERYDAY entry 'TABA,3': expected tables,slots,operations",
                badEntries("", everyDayList));
    }

    @Test
    @DisplayName("slot 48 is reported by its entry")
    void slotFortyEightReported() {
        assertContains(badEntries("TABA,48,delta", ""), "S4_TASK_LIST_WEEKDAY entry 'TABA,48,delta': slot 48 is not in 0..47");
    }

    @Test
    @DisplayName("slot -1 is reported by its entry")
    void slotBelowZeroReported() {
        assertContains(badEntries("TABA,-1,delta", ""), "S4_TASK_LIST_WEEKDAY entry 'TABA,-1,delta': slot -1 is not in 0..47");
    }

    @Test
    @DisplayName("slots 49 and 60 are reported by their entries")
    void slotAboveMaxReported() {
        String message = badEntries("", "TABA,49,delta;TABB,1|60,full");

        assertContains(message, "S4_TASK_LIST_EVERYDAY entry 'TABA,49,delta': slot 49 is not in 0..47");
        assertContains(message, "S4_TASK_LIST_EVERYDAY entry 'TABB,1|60,full': slot 60 is not in 0..47");
    }

    @Test
    @DisplayName("every bad entry of a list is reported in one failure")
    void allBadEntriesOfOneListTogether() {
        String message = badEntries("", "TABA,1,delta;TABA,48,delta;TABB,2;TABZ,3,full;TABB,49,full;TABB,4,full");

        assertEquals(4, message.split("S4_TASK_LIST_EVERYDAY entry '", -1).length - 1, "four bad entries named: " + message);
        assertContains(message, "'TABA,48,delta'");
        assertContains(message, "'TABB,2'");
        assertContains(message, "'TABZ,3,full': unknown table TABZ");
        assertContains(message, "'TABB,49,full'");
        assertNotContains(message, "'TABA,1,delta'");
        assertNotContains(message, "'TABB,4,full'");
    }

    @Test
    @DisplayName("an unknown table is neither recorded nor expected on any day")
    void unknownTableNeverCounted() {
        S4SlotTaskFactory factory = SlotTaskFactories.s4SlotTaskFactory(TestTableCatalogs.ofServices(services), "TABZ,3,full", "TABA,1,delta;TABZ,2,delta", List.of(),
                new SlotScheduledTask(new SchedulersProperties(true)), new IdGenerator());
        try {
            factory.init();
        } catch (RuntimeException expected) {
            // startup fails; what matters here is what was recorded
        }

        assertFalse(factory.getTablesNames().contains("TABZ"), "TABZ is not a recorded table");
        assertFalse(factory.tablesLoadedOn(DayOfWeek.MONDAY).contains("TABZ"), "TABZ is not expected on Monday");
        assertFalse(factory.tablesLoadedOn(DayOfWeek.SATURDAY).contains("TABZ"), "TABZ is not expected on Saturday");
    }

    @Test
    @DisplayName("a delta entry for a table in the full-load view list fails startup naming it")
    void deltaEntryForFullLoadTableFailsStartup() {
        fullLoadViews = List.of("TABB");

        String message = badEntries("TABB,1,delta", "TABA|TABB,2,delta|delete");

        assertContains(message,
                "S4_TASK_LIST_WEEKDAY entry 'TABB,1,delta': table TABB is in S4_FULL_LOAD_VIEW_LIST and takes no delta");
        assertContains(message,
                "S4_TASK_LIST_EVERYDAY entry 'TABA|TABB,2,delta|delete': table TABB is in S4_FULL_LOAD_VIEW_LIST and takes no delta");
        assertNotContains(message, "table TABA is in");
    }

    @Test
    @DisplayName("a full entry for a full-load-list table and a delta entry for another table still register")
    void fullEntryForFullLoadTableStillRegisters() {
        fullLoadViews = List.of("TABB");

        assertEquals(2, parse("TABB,1,full", "TABA,2,delta").size(), "one task per entry");
    }

    @Test
    @DisplayName("an entry with delta and full fails startup naming it")
    void deltaAndFullFailsStartup() {
        assertEquals("Bad S4 slot list entries: S4_TASK_LIST_WEEKDAY entry 'TABA,6,delta|full': "
                        + "operations 'delta|full' need exactly one of delta, full",
                badEntries("TABA,6,delta|full", ""));
    }

    @Test
    @DisplayName("an entry with delete and no delta or full fails startup naming its operations")
    void deleteWithoutLoadFailsStartup() {
        assertEquals("Bad S4 slot list entries: S4_TASK_LIST_WEEKDAY entry 'TABA,6,delete': "
                        + "operations 'delete' need exactly one of delta, full",
                badEntries("TABA,6,delete", ""));
    }

    @Test
    @DisplayName("an entry with delete fails startup when no load listener registers it")
    void deleteWithoutListenerFailsStartup() {
        assertEquals("Bad S4 slot list entries: S4_TASK_LIST_EVERYDAY entry 'TABA,4,full|delete': unknown operation 'delete'",
                badEntriesWith(LoadListener.NONE, "", "TABA,4,full|delete"));
    }

    @Test
    @DisplayName("an entry with an unknown operation word fails startup naming it")
    void unknownOperationFailsStartup() {
        assertEquals("Bad S4 slot list entries: S4_TASK_LIST_WEEKDAY entry 'TABA,6,delte': unknown operation 'delte'",
                badEntries("TABA,6,delte", ""));
    }

    @Test
    @DisplayName("delta, delta|delete, full, full|delete and delete|full each register a task")
    void allowedCombinationsRegister() {
        assertEquals(5, parse("TABA,1,delta;TABA,2,delta|delete;TABA,3,full;TABA,4,full|delete;TABA,5,delete|full", "").size(),
                "one task per entry");
    }
}
