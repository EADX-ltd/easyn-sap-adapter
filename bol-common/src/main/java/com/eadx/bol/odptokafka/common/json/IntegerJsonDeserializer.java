package com.eadx.bol.odptokafka.common.json;

import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.databind.DeserializationContext;
import com.fasterxml.jackson.databind.JsonDeserializer;
import com.fasterxml.jackson.databind.exc.InvalidFormatException;

import java.io.IOException;

import static com.eadx.bol.odptokafka.common.json.Common.MINUS;
import static com.eadx.bol.odptokafka.common.json.Common.changeSignPosition;

/**
 * Reads a SAP integer text into an {@link Integer}: surrounding whitespace is trimmed, blank text is no
 * value ({@code null}) and a trailing minus sign ({@code 42-}) is SAP's form of a negative number. Text
 * that is not an integer throws {@link InvalidFormatException} naming the text and {@code Integer}, so
 * the row's conversion fails instead of carrying a wrong value.
 */
public class IntegerJsonDeserializer extends JsonDeserializer<Integer> {

    @Override
    public Integer deserialize(JsonParser p, DeserializationContext ctxt) throws IOException {
        String original = p.getText().trim();
        if (original.isEmpty()) {
            return null;
        }
        String text = original;
        if (text.endsWith(MINUS)) {
            text = changeSignPosition(text);
        }
        try {
            return Integer.parseInt(text);
        } catch (NumberFormatException e) {
            InvalidFormatException failure = InvalidFormatException.from(p,
                    "Text '" + original + "' is not an Integer", original, Integer.class);
            failure.initCause(e);
            throw failure;
        }
    }

}
