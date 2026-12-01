package com.eadx.bol.odptokafka.adapter.dto.odp.sap;

import lombok.AccessLevel;
import lombok.Data;
import lombok.experimental.Accessors;
import lombok.experimental.FieldDefaults;

/**
 * The result of creating the CDS view of a table, as {@code OdpConnector.createView} returns it: the DDL name SAP
 * returned with {@code $E} appended, the table, a description of the form {@code <SAP message>: <table>}, and the
 * status. It exists only for a recognised status; an unrecognised SAP message is thrown instead. Setters chain.
 */
@Data
@Accessors(chain = true)
@FieldDefaults(level = AccessLevel.PRIVATE)
public class ViewCreationDescription {
    String view;
    String tableName;
    String description;
    ViewCreationStatus viewCreationStatus;
}
