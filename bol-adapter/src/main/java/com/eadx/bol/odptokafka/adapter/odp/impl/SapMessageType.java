package com.eadx.bol.odptokafka.adapter.odp.impl;

/**
 * The TYPE letter of a row of SAP's message table ({@code ET_RETURN}, structure BAPIRET2), as far as the connector
 * acts on it: E and A rows fail the call, W rows are logged as warnings, every other letter (I, S, blank) is
 * informational.
 */
enum SapMessageType {

    /** {@code E}: an error. */
    ERROR("E"),
    /** {@code A}: an abort. */
    ABORT("A"),
    /** {@code W}: a warning. */
    WARNING("W"),
    /** Any other letter (I, S) or none. */
    OTHER("");

    private final String letter;

    SapMessageType(String letter) {
        this.letter = letter;
    }

    /** The type of a TYPE value; the letter matches case-insensitively, an unknown or missing letter is {@link #OTHER}. */
    static SapMessageType of(String type) {
        for (SapMessageType candidate : values()) {
            if (candidate != OTHER && candidate.letter.equalsIgnoreCase(type)) {
                return candidate;
            }
        }
        return OTHER;
    }

    /** Whether a row of this type fails the call that returned it. */
    boolean failsCall() {
        return switch (this) {
            case ERROR, ABORT -> true;
            case WARNING, OTHER -> false;
        };
    }
}
