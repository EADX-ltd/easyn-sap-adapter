package com.eadx.bol.odptokafka.adapter.dto.odp.sap;

import lombok.Data;
import lombok.experimental.Accessors;

/**
 * One ODP view SAP lists for a table, as {@code OdpConnector} returns it: the view's node name, its ABAP display
 * name, the table that was asked for, and a description: SAP's own text for a view whose name starts with {@code Z},
 * a default text naming the table for any other view. Setters chain.
 */
@Data
@Accessors(chain = true)
public class ViewDescription {
    private String view;
    private String abapView;
    private String tableName;
    private String description;

}
