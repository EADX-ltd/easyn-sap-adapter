package com.eadx.bol.odptokafka.adapter.tasks.slot;

import com.eadx.bol.odptokafka.common.exception.BolRuntimeException;
import com.eadx.bol.odptokafka.common.util.IdGenerator;
import com.eadx.bol.odptokafka.adapter.service.base.AbstractOdpService;
import com.eadx.bol.odptokafka.adapter.service.base.LoadMdc;
import com.eadx.bol.odptokafka.adapter.service.base.OdpService;
import com.eadx.bol.odptokafka.adapter.table.SapTable;
import com.eadx.bol.odptokafka.adapter.table.TableCatalog;
import com.eadx.bol.odptokafka.adapter.tasks.slot.SlotTask.CommandWrapper;
import jakarta.annotation.PostConstruct;
import lombok.Getter;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.lang3.StringUtils;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.stereotype.Component;

import java.time.DayOfWeek;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.EnumMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.ConcurrentSkipListSet;
import java.util.function.LongSupplier;

import static com.eadx.bol.odptokafka.common.util.Execution.runCatching;

/**
 * Builds the S/4 slot tasks from the task lists {@code S4_TASK_LIST_WEEKDAY} and {@code S4_TASK_LIST_EVERYDAY} at
 * start-up and registers them with the {@link SlotScheduledTask}; a bean only when {@code s4.scheduler.enabled} is
 * true. Each firing of a task runs the table's delta load (handed to the service as a load wrapper) or its full load
 * (under a new load id). As {@link SlotPlan} it tells which tables load on a given day. Every load calls the
 * {@link LoadListener} set by {@link #setLoadListener(LoadListener)} around it, a listener that does nothing unless
 * one is set; the listener keeps whatever bookkeeping the load needs beyond sending its rows.
 */
@Component
@Slf4j
@ConditionalOnProperty(name = "s4.scheduler.enabled", havingValue = "true")
@EnableConfigurationProperties({S4Properties.class, ApplicationSchedulerS4Properties.class})
public class S4SlotTaskFactory implements SlotPlan {

    public static final int MAX_SLOT = SlotScheduledTask.SLOTS_PER_DAY - 1;

    private final TableCatalog catalog;
    private final String weekdayListText;
    private final String everydayListText;
    private final SlotScheduledTask slotScheduledTask;
    private final IdGenerator idGenerator;

    @Getter
    private final Set<String> tablesNames = new ConcurrentSkipListSet<>();

    // the tables with a known service, by the list they were configured in
    private final Map<TaskList, Set<String>> tablesByList = new EnumMap<>(Map.of(
            TaskList.WEEKDAY, new ConcurrentSkipListSet<>(),
            TaskList.EVERYDAY, new ConcurrentSkipListSet<>()));

    // the delta poll skips these tables, so a delta slot entry for one would never run
    private final List<String> fullLoadViewsList;

    private LoadListener loadListener = LoadListener.NONE;

    /**
     * Creates the factory of the S/4 slot tasks from the bound settings.
     *
     * @param catalog the tables of the role; a task-list table is looked up in it under its name rule
     * @param s4Properties the S/4 settings; the factory reads the two slot task lists
     * @param schedulerS4Properties the S/4 slot scheduler settings; the factory reads the tables the delta poll skips
     * @param slotScheduledTask the scheduler of the slot tasks
     * @param idGenerator the context's generator of the load ids
     */
    @Autowired
    public S4SlotTaskFactory(TableCatalog catalog,
                             S4Properties s4Properties,
                             ApplicationSchedulerS4Properties schedulerS4Properties,
                             SlotScheduledTask slotScheduledTask,
                             IdGenerator idGenerator) {
        this.catalog = catalog;
        this.weekdayListText = s4Properties.task().list().weekDay();
        this.everydayListText = s4Properties.task().list().everyDay();
        this.fullLoadViewsList = List.copyOf(schedulerS4Properties.fullLoadViews());
        this.slotScheduledTask = slotScheduledTask;
        this.idGenerator = idGenerator;
    }

    /**
     * Sets the listener every slot load calls: a full load inside its MDC before its pending load id is registered, a
     * delta load inside its queued wrapper, under the table lock, before the delta reset. Without a listener bean the
     * factory keeps {@link LoadListener#NONE}.
     *
     * @param loadListener the listener; a throw from its {@code loadStarting} aborts the load
     */
    @Autowired(required = false)
    public void setLoadListener(LoadListener loadListener) {
        this.loadListener = Objects.requireNonNull(loadListener, "loadListener");
    }

    private static final String BAD_SHAPE = "expected tables,slots,operations";

    /** One valid entry of a slot task list. */
    private record SlotEntry(List<String> tables, List<Integer> slots, SlotCommand command, TaskList taskList) {
    }

    /** The result of parsing one entry: the entry when {@code reasons} is empty, otherwise null and a reason per defect. */
    private record ParsedEntry(SlotEntry entry, List<String> reasons) {
    }

    /**
     * Validates every entry of both task lists (shape {@code tables,slots,operations}, each slot in 0..{@value #MAX_SLOT},
     * each table known to a service, operations exactly one of {@code delta}, {@code full}, plus any word the load listener
     * registers in {@link LoadListener#operationWords()}, no {@code delta} for a table in the full-load view list); with
     * any bad entry it throws one exception naming all of them before any task is
     * registered or any table recorded, so startup fails. Otherwise it registers the tasks of every entry.
     */
    @PostConstruct
    public void init() {
        List<String> badEntries = new ArrayList<>();
        List<SlotEntry> entries = new ArrayList<>();
        entries.addAll(parseTasks(weekdayListText, TaskList.WEEKDAY, badEntries));
        entries.addAll(parseTasks(everydayListText, TaskList.EVERYDAY, badEntries));

        if (!badEntries.isEmpty()) {
            String message = "Bad S4 slot list entries: " + String.join("; ", badEntries);
            throw BolRuntimeException.withMessage(message);
        }

        entries.forEach(entry -> {
            log.info("Task components: tables - {}, slots - {}, operations - {}, task list - {}",
                    entry.tables(), entry.slots(), entry.command(), entry.taskList().envVar());
            createTasks(entry.tables(), entry.slots(), entry.command(), entry.taskList());
        });
    }

    /**
     * The tables with a known service that are loaded on the given day: the every-day tables always, the weekday-only
     * tables Monday to Friday.
     */
    @Override
    public Set<String> tablesLoadedOn(DayOfWeek day) {
        Set<String> expected = new TreeSet<>();
        tablesByList.forEach((list, tables) -> {
            if (list.runsOn(day)) {
                expected.addAll(tables);
            }
        });
        return expected;
    }

    private List<SlotEntry> parseTasks(String listText, TaskList list, List<String> badEntries) {
        if (StringUtils.isBlank(listText)) {
            log.warn("{} task list is empty", list.envVar());
            return List.of();
        }

        List<SlotEntry> entries = new ArrayList<>();
        Arrays.stream(listText.split(";"))
                .map(String::trim)
                .filter(StringUtils::isNotBlank)
                .forEach(task -> {
                    log.info("Processing task {}", task);
                    ParsedEntry parsed = parseEntry(task, list);
                    if (parsed.reasons().isEmpty()) {
                        entries.add(parsed.entry());
                    } else {
                        badEntries.add(list.envVar() + " entry '" + task + "': " + String.join(", ", parsed.reasons()));
                    }
                });
        return entries;
    }

    /** Parses one trimmed entry into the entry, or into a reason per defect when it has any. */
    private ParsedEntry parseEntry(String task, TaskList list) {
        String[] components = task.split(",", -1);
        if (components.length != 3 || Arrays.stream(components).anyMatch(component -> getSubComponents(component).isEmpty())) {
            return new ParsedEntry(null, List.of(BAD_SHAPE));
        }

        List<String> reasons = new ArrayList<>();

        List<String> tables = getSubComponents(components[0]);
        Optional<SlotCommand> command = SlotCommand.parse(getSubComponents(components[2]),
                loadListener.operationWords(), reasons);
        List<Integer> slots = new ArrayList<>();
        for (String slotText : getSubComponents(components[1])) {
            parseSlot(slotText, reasons).ifPresent(slots::add);
        }
        tables.stream()
                .filter(table -> findTable(table).isEmpty())
                .forEach(table -> reasons.add("unknown table " + table));
        if (command.filter(c -> c.load() == SlotCommand.Load.DELTA).isPresent()) {
            tables.stream()
                    .filter(table -> fullLoadViewsList.stream()
                            .anyMatch(view -> TableCatalog.normalise(view).equals(TableCatalog.normalise(table))))
                    .forEach(table -> reasons.add("table " + table + " is in S4_FULL_LOAD_VIEW_LIST and takes no delta"));
        }

        return reasons.isEmpty()
                ? new ParsedEntry(new SlotEntry(tables, slots, command.orElseThrow(), list), List.of())
                : new ParsedEntry(null, reasons);
    }

    private static Optional<Integer> parseSlot(String slotText, List<String> reasons) {
        int slot;
        try {
            slot = Integer.parseInt(slotText.trim());
        } catch (NumberFormatException e) {
            reasons.add("slot '" + slotText + "' is not a number");
            return Optional.empty();
        }
        if (slot < 0 || slot > MAX_SLOT) {
            reasons.add("slot " + slot + " is not in 0.." + MAX_SLOT);
            return Optional.empty();
        }
        return Optional.of(slot);
    }

    private void createTasks(List<String> tables, List<Integer> slots, SlotCommand command, TaskList list) {
        tables.forEach(tableName -> {
            SapTable table = getTable(tableName);
            OdpService<String, ?, ?> odpService = table.service().orElseThrow();
            tablesNames.add(table.name());
            tablesByList.get(list).add(table.name());
            slots.forEach(slot -> {
                SlotTask slotTask = SlotTask.builder()
                        .slotNumber(slot)
                        .taskList(list)
                        .command(buildCommandWrapper(command, odpService, slot))
                        .oneTime(false)
                        .build();

                log.info("Creating task {}", slotTask);
                slotScheduledTask.registerTask(slotTask);
            });
        });
    }

    private CommandWrapper buildCommandWrapper(SlotCommand command, OdpService<String, ?, ?> odpService, int currentSlot) {
        return deleteBefore -> runCatching(log, "slot " + currentSlot + " task " + command + " of " + odpService.getTableName(),
                () -> runSlotCommand(command, odpService, currentSlot, deleteBefore));
    }

    /** Runs one firing of a slot: the delta or the full load of the command. */
    private void runSlotCommand(SlotCommand command, OdpService<String, ?, ?> odpService, int currentSlot, long deleteBefore) {
        switch (command.load()) {
            case DELTA -> queueDeltaLoad(odpService, currentSlot, command, deleteBefore);
            case FULL -> runFullLoad(odpService, currentSlot, command, deleteBefore);
            default -> throw new IllegalStateException("Unhandled load kind " + command.load());
        }
    }

    /** The delta path: hands the service a load wrapper that resets the delta and loads under the table lock. */
    private void queueDeltaLoad(OdpService<String, ?, ?> odpService, int currentSlot, SlotCommand command, long deleteBefore) {
        log.info("Resetting delta for table {} in slot {}", odpService.getTableName(), currentSlot);
        odpService.addLoadWrapper(buildDeltaWrapper(odpService, command, deleteBefore));
    }

    /** The full-load path: runs the full load under a new load id, inside the load's MDC. */
    private void runFullLoad(OdpService<String, ?, ?> odpService, int currentSlot, SlotCommand command, long deleteBefore) {
        Long loadId = idGenerator.generate();
        // the MDC covers the trigger line and the listener's calls before and after the table lock as well
        try (LoadMdc.Scope ignored = LoadMdc.open(odpService.getTableName(), loadId)) {
            log.info("Triggering fullLoad for table {} in slot {}", odpService.getTableName(), currentSlot);
            LoadStart start = new LoadStart(odpService, OdpService.ExtractionMode.F, loadId, command.extraWords(), deleteBefore);
            // the table lock covers the SAP load only; the load id is set under it
            observed(start, () -> odpService.loadBatches(OdpService.ExtractionMode.F, loadId));
        }
    }

    /** The DELTA slot command: resets the delta and loads through the {@code load} handle the service hands it under its table lock. */
    private <KEY, DTO, AVRO> AbstractOdpService.OdpLoadWrapper<KEY, DTO, AVRO> buildDeltaWrapper(
            OdpService<String, ?, ?> odpService,
            SlotCommand command,
            long deleteBefore
    ) {
        LoadStart start = new LoadStart(odpService, OdpService.ExtractionMode.D, null, command.extraWords(), deleteBefore);
        // the listener is called inside the wrapper, so under the table lock and before the delta reset
        return load -> observed(start, () -> {
            odpService.resetDelta();
            return load.load(OdpService.ExtractionMode.D);
        });
    }

    /**
     * Runs one load between the listener's calls: {@code loadStarting} first, whose throw aborts the load, then the
     * load; its row count goes to {@code loadReturned}, its failure to {@code loadFailed} and is rethrown.
     */
    private long observed(LoadStart start, LongSupplier load) {
        LoadObservation observation = loadListener.loadStarting(start);
        long rowsSent;
        try {
            rowsSent = load.getAsLong();
        } catch (RuntimeException e) {
            observation.loadFailed(e);
            throw e;
        }
        observation.loadReturned(rowsSent);
        return rowsSent;
    }

    private static List<String> getSubComponents(String subComponents) {
        return Arrays.asList(StringUtils.split(subComponents.trim(), "|"));
    }

    /** The table of a task-list name when the role has a service for it. */
    private Optional<SapTable> findTable(String tableName) {
        return catalog.find(tableName).filter(table -> table.service().isPresent());
    }

    private SapTable getTable(String tableName) {
        return findTable(tableName)
                .orElseThrow(() -> BolRuntimeException.withMessage("Invalid table name: " + tableName));
    }
}
