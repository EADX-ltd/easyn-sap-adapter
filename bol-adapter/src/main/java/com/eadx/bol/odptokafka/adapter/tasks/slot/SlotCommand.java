package com.eadx.bol.odptokafka.adapter.tasks.slot;

import java.util.List;
import java.util.Optional;
import java.util.Set;

/**
 * What one slot of an S4 slot list entry runs, parsed once from the entry's operations component.
 *
 * @param load       the load the slot runs: a delta or a full load
 * @param extraWords the entry's operation words besides its load, each registered by the load listener, in entry
 *                   order without repeats
 */
record SlotCommand(Load load, List<String> extraWords) {

    private static final String DELTA = "delta";
    private static final String FULL = "full";
    private static final String DELETE = "delete";

    /** The load a slot runs. */
    enum Load {
        /** Resets the delta and loads the changes since the last delta. */
        DELTA,
        /** Loads the whole view under a new load id. */
        FULL
    }

    SlotCommand {
        extraWords = List.copyOf(extraWords);
    }

    /**
     * Parses the words of an operations component. Allowed are exactly one of {@code delta}, {@code full}, plus any word
     * the load listener registers, in any order; words are matched exactly, case sensitive.
     *
     * @param words      the words of the operations component, as split from the entry
     * @param registered the words besides {@code delta} and {@code full} the load listener registers
     * @param reasons    receives one reason per defect: each unknown word, or else a missing or doubled load
     * @return the command, or empty when a reason was added
     */
    static Optional<SlotCommand> parse(List<String> words, Set<String> registered, List<String> reasons) {
        List<String> unknown = words.stream()
                .filter(word -> !isLoad(word) && !registered.contains(word))
                .toList();
        if (!unknown.isEmpty()) {
            unknown.forEach(word -> reasons.add("unknown operation '" + word + "'"));
            return Optional.empty();
        }
        boolean delta = words.contains(DELTA);
        if (delta == words.contains(FULL)) {
            reasons.add("operations '" + String.join("|", words) + "' need exactly one of delta, full");
            return Optional.empty();
        }
        List<String> extra = words.stream()
                .filter(word -> !isLoad(word))
                .distinct()
                .toList();
        return Optional.of(new SlotCommand(delta ? Load.DELTA : Load.FULL, extra));
    }

    /**
     * Whether the slot's load replaces the table's rows loaded before the slot's cutoff: the consumers of the table's
     * topic delete them once the new rows are in. The deferred delete of the factory still reads it until the load
     * listener that registers {@code delete} owns the word.
     *
     * @return {@code true} when the entry has {@code delete}
     */
    boolean delete() {
        return extraWords.contains(DELETE);
    }

    private static boolean isLoad(String word) {
        return DELTA.equals(word) || FULL.equals(word);
    }
}
