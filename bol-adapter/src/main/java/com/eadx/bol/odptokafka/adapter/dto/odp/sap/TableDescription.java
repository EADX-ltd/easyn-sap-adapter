package com.eadx.bol.odptokafka.adapter.dto.odp.sap;

import lombok.Data;
import lombok.experimental.Accessors;

/**
 * One SAP table found by {@code OdpConnector.getTables}: its name (SAP field {@code TABNAME}) and its short text
 * ({@code DDTEXT}). Setters chain.
 */
@Data
@Accessors(chain = true)
public class TableDescription {
    private String name;
    private String description;
}
