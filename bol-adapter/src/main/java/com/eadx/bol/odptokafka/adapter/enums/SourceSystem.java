package com.eadx.bol.odptokafka.adapter.enums;

/**
 * Where a table's records come from: {@code S4} for SAP tables read over ODP, {@code CSV} for the external views
 * ({@code BaseExternalView} subclasses) loaded from CSV.
 */
public enum SourceSystem {
    /** An SAP S/4 table: records arrive by ODP extraction. */
    S4,
    /** An external view: records arrive by CSV import, not by ODP. */
    CSV
}
