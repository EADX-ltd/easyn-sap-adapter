package com.eadx.bol.odptokafka.adapter.odp.impl;

import com.sap.conn.jco.JCoTable;
import org.apache.commons.lang3.StringUtils;

import java.util.ArrayList;
import java.util.List;

/**
 * One row of SAP's message table ({@code ET_RETURN}, structure BAPIRET2): the TYPE letter, the MESSAGE text and the
 * message class (ID) and NUMBER, as read from the table.
 */
record SapReturnRow(String type, String message, String id, String number) {

    /** Every row of the table, in table order, read once. */
    static List<SapReturnRow> readAll(JCoTable table) {
        int size = table.getNumRows();
        List<SapReturnRow> rows = new ArrayList<>(size);
        for (int i = 0; i < size; i++) {
            table.setRow(i);
            rows.add(new SapReturnRow(table.getString("TYPE"), table.getString("MESSAGE"),
                    table.getString("ID"), table.getString("NUMBER")));
        }
        return rows;
    }

    /** The classification of this row's TYPE letter. */
    SapMessageType messageType() {
        return SapMessageType.of(type);
    }

    /** Whether TYPE and MESSAGE are both blank, a row SAP pads the table with. */
    boolean isBlank() {
        return StringUtils.isBlank(type) && StringUtils.isBlank(message);
    }

    /** The row as {@code [TYPE] MESSAGE}, the form the call's error message joins. */
    String describe() {
        return "[" + type + "] " + message;
    }
}
