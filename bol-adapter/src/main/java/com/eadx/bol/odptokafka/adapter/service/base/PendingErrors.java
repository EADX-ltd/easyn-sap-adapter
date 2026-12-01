package com.eadx.bol.odptokafka.adapter.service.base;

import java.util.ArrayList;
import java.util.List;

/**
 * Immutable set of errors not read yet: the newest {@code max} errors, oldest first, and how many older ones were
 * dropped. {@link #add} has no side effects, so
 * {@link java.util.concurrent.atomic.AtomicReference#updateAndGet} may re-apply it.
 *
 * @param errors  the kept errors, oldest first
 * @param dropped how many older errors were dropped
 */
record PendingErrors(List<String> errors, int dropped) {

    /** No pending error. */
    static final PendingErrors NONE = new PendingErrors(List.of(), 0);

    PendingErrors add(String error, int max) {
        List<String> all = new ArrayList<>(errors.size() + 1);
        all.addAll(errors);
        all.add(error);
        int overflow = Math.max(0, all.size() - max);
        return new PendingErrors(List.copyOf(all.subList(overflow, all.size())), dropped + overflow);
    }

    boolean isEmpty() {
        return errors.isEmpty() && dropped == 0;
    }

    String render() {
        String joined = String.join("\n", errors);
        return dropped > 0 ? "(" + dropped + " earlier errors dropped)\n" + joined : joined;
    }
}
