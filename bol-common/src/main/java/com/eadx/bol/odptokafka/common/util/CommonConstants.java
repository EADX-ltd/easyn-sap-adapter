package com.eadx.bol.odptokafka.common.util;

/**
 * Constants shared across modules. {@link #KEY_SEPARATOR} joins the parts of a composite record key; parts that
 * contain it are escaped by the key encoder, so a key splits back into its parts.
 */
public final class CommonConstants {

    private CommonConstants() {
    }

    public static final String KEY_SEPARATOR = ".";
}
