package com.eadx.bol.odptokafka.adapter.odp;

import com.sap.conn.jco.JCoTable;
import lombok.Data;
import lombok.experimental.Accessors;

/**
 * One page of an ODP fetch: {@code data} holds the rows SAP exported as {@code ET_DATA_SET}, {@code index} the column
 * list of {@code ET_PROJECTION} the rows are decoded with. Setters chain.
 */
@Data
@Accessors(chain = true)
public class JcoData {
    private JCoTable data;
    private JCoTable index;
}
