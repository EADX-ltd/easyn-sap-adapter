package com.eadx.bol.odptokafka.adapter.service.base;

import com.eadx.bol.odptokafka.common.exception.BolRuntimeException;

import java.io.Serial;

/**
 * A read of a record key the table's record store does not hold; the REST layer answers 404. It is a
 * {@link BolRuntimeException}, so callers that catch that type keep catching it.
 */
public class RecordNotFoundException extends BolRuntimeException {

    @Serial
    private static final long serialVersionUID = 1L;

    /**
     * Creates the miss for one key.
     *
     * @param key the record key the record store does not hold
     */
    public RecordNotFoundException(Object key) {
        super("Entry with key : " + key + " was not found", null);
    }
}
