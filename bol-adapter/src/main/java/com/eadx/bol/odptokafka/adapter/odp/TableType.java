package com.eadx.bol.odptokafka.adapter.odp;

/**
 * The kind of SAP table a CDS view is created for: master data or transactional data. SAP's view
 * creation function marks a master-data view with its {@code IV_MASTER} flag.
 */
public enum TableType {
    /** A master-data table; its view is created with {@code IV_MASTER} set. */
    MASTER_DATA,
    /** A transactional table; its view is created without {@code IV_MASTER}. */
    TRANSACTIONAL
}
