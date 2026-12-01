package com.eadx.bol.odptokafka.adapter.tasks.slot;

import com.eadx.bol.odptokafka.adapter.table.TableCatalog;
import com.eadx.bol.odptokafka.common.util.IdGenerator;

import java.util.List;
import java.util.Set;

/**
 * Builds an {@link S4SlotTaskFactory} for a test from the text of its two task lists and its full-load tables, wrapping
 * them in the settings records its one constructor takes. Shipped in the bol-adapter test-jar.
 */
public final class SlotTaskFactories {

    /**
     * The load listener that registers the operation word {@code delete} and observes nothing: every load runs as it
     * would without a listener, and a task list with {@code delete} parses.
     */
    public static final LoadListener DELETE_WORD = new DeleteWordListener();

    private SlotTaskFactories() {
    }

    /**
     * Creates the factory of the S/4 slot tasks through its constructor, with the given task lists and full-load tables
     * as its bound settings; the factory keeps {@link LoadListener#NONE}, so every load runs and nothing observes it.
     *
     * @param catalog the tables of the role; a task-list table is looked up in it under its name rule
     * @param weekdayListText the text of the task list that runs on weekdays only, or {@code null} for none
     * @param everydayListText the text of the task list that runs every day, or {@code null} for none
     * @param fullLoadViews the tables the delta poll skips; a delta slot entry for one is refused
     * @param slotScheduledTask the scheduler of the slot tasks
     * @param idGenerator the generator of the load ids
     * @return the factory, not yet initialised
     */
    public static S4SlotTaskFactory s4SlotTaskFactory(TableCatalog catalog,
                                                      String weekdayListText,
                                                      String everydayListText,
                                                      List<String> fullLoadViews,
                                                      SlotScheduledTask slotScheduledTask,
                                                      IdGenerator idGenerator) {
        S4Properties s4Properties = new S4Properties(new S4Properties.Scheduler(null),
                new S4Properties.Task(new S4Properties.TaskList(weekdayListText, everydayListText)),
                new S4Properties.Statistics(new S4Properties.Tables(null)));
        return new S4SlotTaskFactory(catalog, s4Properties,
                new ApplicationSchedulerS4Properties(fullLoadViews), slotScheduledTask,
                idGenerator);
    }

    /**
     * Creates the factory of the S/4 slot tasks through its constructor, with the given task lists and full-load tables
     * as its bound settings, and sets the listener every load it runs calls; the task lists accept the operation words
     * that listener registers.
     *
     * @param catalog the tables of the role; a task-list table is looked up in it under its name rule
     * @param weekdayListText the text of the task list that runs on weekdays only, or {@code null} for none
     * @param everydayListText the text of the task list that runs every day, or {@code null} for none
     * @param fullLoadViews the tables the delta poll skips; a delta slot entry for one is refused
     * @param slotScheduledTask the scheduler of the slot tasks
     * @param idGenerator the generator of the load ids
     * @param loadListener the listener called around every load
     * @return the factory, not yet initialised
     */
    public static S4SlotTaskFactory s4SlotTaskFactory(TableCatalog catalog,
                                                      String weekdayListText,
                                                      String everydayListText,
                                                      List<String> fullLoadViews,
                                                      SlotScheduledTask slotScheduledTask,
                                                      IdGenerator idGenerator,
                                                      LoadListener loadListener) {
        S4SlotTaskFactory factory = s4SlotTaskFactory(catalog, weekdayListText, everydayListText, fullLoadViews,
                slotScheduledTask, idGenerator);
        factory.setLoadListener(loadListener);
        return factory;
    }

    /** Registers {@code delete} and returns {@link LoadObservation#NONE} for every load. */
    private static final class DeleteWordListener implements LoadListener {
        @Override
        public LoadObservation loadStarting(LoadStart start) {
            return LoadObservation.NONE;
        }

        @Override
        public Set<String> operationWords() {
            return Set.of("delete");
        }
    }
}
