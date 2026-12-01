package com.eadx.bol.odptokafka.app.testtables;

import java.util.function.Function;

import static com.eadx.bol.odptokafka.adapter.util.KeyEncoding.convertToString;
import static com.eadx.bol.odptokafka.adapter.util.KeyEncoding.encodeKey;

/**
 * Test-only key extractor of {@link TwoPartKeyRow}, written as a table's key extractor is: each key part through the
 * product's key helpers, in key order.
 */
public class TwoPartKeyExtractor implements Function<TwoPartKeyRow, String> {

    @Override
    public String apply(TwoPartKeyRow row) {
        return encodeKey(convertToString(row.first()), convertToString(row.second()));
    }
}
