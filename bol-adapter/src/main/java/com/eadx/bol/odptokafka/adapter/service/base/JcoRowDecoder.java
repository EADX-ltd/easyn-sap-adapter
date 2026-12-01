package com.eadx.bol.odptokafka.adapter.service.base;

import com.sap.conn.jco.JCoMetaData;
import com.sap.conn.jco.JCoTable;

import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Decodes one row of an ODP {@code RODPS_REPL_ODP_FETCH_COLUMN} page: the row's {@code COLUMN}/{@code VALUE} cells,
 * resolved against the page's {@code ET_PROJECTION}, become a row map without the {@code ODQ_*} columns, plus a deleted
 * flag set by an {@code ODQ_CHANGEMODE} cell equal to {@code D}.
 */
final class JcoRowDecoder {

    private static final String ODQ_PREFIX = "ODQ_";
    private static final String CHANGE_MODE = "ODQ_CHANGEMODE";
    private static final String DELETED_MODE = "D";
    private static final String COLUMN_FIELD = "COLUMN";
    private static final String VALUE_FIELD = "VALUE";

    /**
     * One decoded row: the field values by column name, in cell order, and whether SAP marked the row deleted. The map
     * is mutable on purpose: {@code convertToDto} adds the client field to it.
     */
    record DecodedRow(Map<String, String> values, boolean deleted) {
    }

    /**
     * The positions of the {@code COLUMN} and {@code VALUE} fields in the nested cell tables of one page. Every row of
     * a page carries a cell table of the same type, so the positions are resolved once per page instead of by name per
     * cell.
     */
    record CellFields(int column, int value) {

        /** The field positions read from the metadata of one cell table of the page (its first row's). */
        static CellFields of(JCoTable cells) {
            final JCoMetaData meta = cells.getMetaData();
            return new CellFields(meta.indexOf(COLUMN_FIELD), meta.indexOf(VALUE_FIELD));
        }
    }

    private JcoRowDecoder() {
    }

    /** The column names of a page, by position: the {@code FIELDNAME} of each {@code ET_PROJECTION} row. */
    static String[] columns(JCoTable projection) {
        final int n = projection.getNumRows();
        final String[] cols = new String[n];
        projection.firstRow();
        for (int i = 0; i < n; i++, projection.nextRow()) {
            cols[i] = projection.getString("FIELDNAME");
        }
        return cols;
    }

    /**
     * Decodes the cells of one data row ({@code ET_DATA_SET} row's nested table). Cells whose 1-based {@code COLUMN}
     * lies outside {@code columns} are skipped; trailing blanks are removed, leading blanks kept; {@code ODQ_*}
     * columns are read for the change mode and left out of the map.
     */
    static DecodedRow decode(JCoTable record, String[] columns) {
        return decode(record, columns, CellFields.of(record));
    }

    /**
     * Decodes the cells of one data row as {@link #decode(JCoTable, String[])} does, reading each cell's
     * {@code COLUMN} and {@code VALUE} by the positions {@code fields} resolved once for the row's page.
     */
    static DecodedRow decode(JCoTable record, String[] columns, CellFields fields) {
        final int columnField = fields.column();
        final int valueField = fields.value();
        final int ncols = record.getNumRows();
        final Map<String, String> values = new LinkedHashMap<>(Math.max(16, ncols * 2));
        boolean deleted = false;

        record.firstRow();
        for (int j = 0; j < ncols; j++, record.nextRow()) {
            int column = record.getInt(columnField); // 1-based
            if (column <= 0 || column > columns.length) {
                continue;
            }
            String key = columns[column - 1];
            String val = record.getString(valueField);
            if (val != null) {
                val = val.stripTrailing();
            }
            if (key != null && key.startsWith(ODQ_PREFIX)) {
                deleted |= isDeleteMarker(key, val);
                continue;
            }
            values.put(key, val);
        }
        return new DecodedRow(values, deleted);
    }

    private static boolean isDeleteMarker(String key, String val) {
        return CHANGE_MODE.equals(key) && DELETED_MODE.equals(val);
    }
}
