package com.eadx.bol.odptokafka.adapter.tasks.slot;

import com.eadx.bol.odptokafka.adapter.service.base.OdpService;

import java.util.List;

/**
 * What a slot load is about to load, as a {@link LoadListener} is told before it starts.
 *
 * @param service        the ODP service of the table the load reads
 * @param mode           the extraction mode: {@code F} for a full load, {@code D} for a delta load
 * @param loadId         the load id of a full load; {@code null} for a delta load
 * @param operationWords the extra operation words of the slot list entry beyond its load word, such as
 *                       {@code delete}; empty when the entry has none
 * @param firingTime     the slot's firing time, in epoch milliseconds
 */
public record LoadStart(OdpService<String, ?, ?> service, OdpService.ExtractionMode mode, Long loadId,
                        List<String> operationWords, long firingTime) {

    /**
     * Copies the operation words, so the start does not change when the caller's list does.
     *
     * @param service        the ODP service of the table the load reads
     * @param mode           the extraction mode: {@code F} for a full load, {@code D} for a delta load
     * @param loadId         the load id of a full load; {@code null} for a delta load
     * @param operationWords the extra operation words of the slot list entry beyond its load word; not {@code null}
     * @param firingTime     the slot's firing time, in epoch milliseconds
     */
    public LoadStart {
        operationWords = List.copyOf(operationWords);
    }
}
