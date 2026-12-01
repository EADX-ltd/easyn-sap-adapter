package com.eadx.bol.odptokafka.common.json;

final class Common {

    private Common() {
    }

    static final String MINUS = "-";

    static String changeSignPosition(String text) {
        return MINUS + text.substring(0, text.length() - 1);
    }
}
