package com.eadx.bol.odptokafka.common.json;

import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.databind.DeserializationContext;
import com.fasterxml.jackson.databind.JsonDeserializer;
import com.fasterxml.jackson.databind.exc.InvalidFormatException;

import java.io.IOException;

/**
 * Reads a SAP flag text into a {@link Boolean}: {@code X} in any case is true, the literals {@code true}
 * and {@code false} (any case) are themselves, and blank or empty text is no value ({@code null}), the
 * same as an absent (initial) flag. Surrounding whitespace is ignored. Any other text throws
 * {@link InvalidFormatException} naming the field and the value, so no SAP indicator value becomes
 * {@code false} silently. An instance from {@link #forPrimitive()} reads blank text (and a JSON
 * {@code null}) as {@code false}, for a primitive {@code boolean} target, which cannot hold {@code null}.
 */
public class BooleanJsonDeserializer extends JsonDeserializer<Boolean> {

    /** The value of blank text and of a JSON {@code null}: {@code null}, or {@code false} for a primitive target. */
    private final Boolean blankValue;

    /** Creates the deserializer for a {@link Boolean} target: blank text and a JSON {@code null} read as null. */
    public BooleanJsonDeserializer() {
        this(null);
    }

    private BooleanJsonDeserializer(Boolean blankValue) {
        this.blankValue = blankValue;
    }

    /**
     * Creates the deserializer for a primitive {@code boolean} target: blank text and a JSON {@code null} read
     * as {@code false}; every other value reads as with the no-argument constructor.
     *
     * @return a deserializer whose blank value is {@code false}
     */
    public static BooleanJsonDeserializer forPrimitive() {
        return new BooleanJsonDeserializer(Boolean.FALSE);
    }

    /**
     * The value of a JSON {@code null}: the blank value of this instance.
     *
     * @param ctxt the deserialization context; not used
     * @return {@code null}, or {@code false} for an instance from {@link #forPrimitive()}
     */
    @Override
    public Boolean getNullValue(DeserializationContext ctxt) {
        return blankValue;
    }

    /**
     * Maps the current text token to a flag value.
     *
     * @param p    the parser positioned on the flag's value
     * @param ctxt the deserialization context; not used and may be {@code null}
     * @return {@code true}, {@code false}, or the blank value for blank text
     * @throws InvalidFormatException if the text is neither {@code X}, blank, {@code true} nor {@code false}
     * @throws IOException            if the parser cannot read the token
     */
    @Override
    public Boolean deserialize(JsonParser p, DeserializationContext ctxt) throws IOException {
        String text = p.getText();
        if (text == null || text.isBlank()) {
            return blankValue;
        }
        text = text.trim();
        if ("X".equalsIgnoreCase(text) || "true".equalsIgnoreCase(text)) {
            return Boolean.TRUE;
        }
        if ("false".equalsIgnoreCase(text)) {
            return Boolean.FALSE;
        }
        throw InvalidFormatException.from(p, "SAP flag " + p.currentName() + " holds '" + text
                + "'; only X, blank, true or false are accepted", text, Boolean.class);
    }
}
