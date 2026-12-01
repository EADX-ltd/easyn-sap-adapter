package com.eadx.bol.odptokafka.common.json;

import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.databind.DeserializationContext;
import com.fasterxml.jackson.databind.JsonDeserializer;

import java.io.IOException;

import static com.eadx.bol.odptokafka.common.json.Common.MINUS;
import static com.eadx.bol.odptokafka.common.json.Common.changeSignPosition;

/**
 * Reads a {@link Short} from JSON text, accepting SAP's trailing minus sign: {@code "12-"} gives -12. The text is
 * trimmed first. Blank text, a non-number or a value outside the short range fails with a
 * {@link NumberFormatException}, not a Jackson exception.
 */
public class ShortJsonDeserializer extends JsonDeserializer<Short> {

    @Override
    public Short deserialize(JsonParser p, DeserializationContext ctxt) throws IOException {
        String text = p.getText().trim();
        if (text.endsWith(MINUS)) {
            text = changeSignPosition(text);
        }
        return Short.parseShort(text);
    }

}
