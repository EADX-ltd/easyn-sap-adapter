package com.eadx.bol.odptokafka.adapter.sample;

import org.springframework.stereotype.Component;

import java.util.function.Function;

import static com.eadx.bol.odptokafka.adapter.util.KeyEncoding.convertToString;
import static com.eadx.bol.odptokafka.adapter.util.KeyEncoding.encodeKey;

/**
 * Extension point "key extractor" of the sample table: the Kafka record key of a row is its single key field
 * {@code SALESORGANIZATION}, escaped as the table-topic contract states.
 */
@Component
public class SalesOrganizationDexKeyExtractor implements Function<CSALESORGANIZATIONDEX, String> {

    @Override
    public String apply(CSALESORGANIZATIONDEX row) {
        return encodeKey(convertToString(row.getSALESORGANIZATION()));
    }
}
