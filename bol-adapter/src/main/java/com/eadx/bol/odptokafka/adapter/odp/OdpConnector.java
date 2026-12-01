package com.eadx.bol.odptokafka.adapter.odp;

import com.eadx.bol.odptokafka.adapter.dto.odp.sap.TableDescription;
import com.eadx.bol.odptokafka.adapter.dto.odp.sap.ViewCreationDescription;
import com.eadx.bol.odptokafka.adapter.dto.odp.sap.ViewDescription;

import java.util.List;

/**
 * The SAP metadata calls of the product: CDS views of a table, view creation, record counts and table search. Each
 * method makes one RFC call (one per table for {@link #getViewsNamesAndDescription()}) on the destination of
 * {@link OdpDataProvider}, so it waits for the SAP connection to open first. A function module missing on the SAP side
 * fails with a {@code BolRuntimeException} naming the module and the table.
 */
public interface OdpConnector {
    /**
     * The CDS views of every table of the catalog, gathered with
     * {@link #getViewNameAndDescription(String)} per table; tables SAP knows no view for are left out.
     *
     * @return the views of all tables of the catalog, in the order of the catalog; empty when SAP has none
     * @throws com.eadx.bol.odptokafka.common.exception.BolRuntimeException when an RFC call fails
     */
    List<ViewDescription> getViewsNamesAndDescription();

    /**
     * The CDS views of every table of the catalog, gathered with
     * {@link #getViewNameAndDescription(String)} per table. Every table's call is made: a table whose call fails is
     * recorded with its exception and the next table is called, so a table's RFC failure never ends the listing.
     *
     * @return the views of the tables that answered and one {@link TableViewFailure} per table that did not, in the
     *         order of the catalog
     */
    ViewListing listViews();

    /**
     * The CDS views SAP's {@code ZGET_CDS_VIEW} lists for a table. A view whose name starts with {@code Z} carries
     * SAP's description; any other view carries a default text naming the table.
     *
     * @param tableName the SAP table name
     * @return the table's views; empty (and a warning logged) when SAP lists none
     * @throws com.eadx.bol.odptokafka.common.exception.BolRuntimeException when the RFC call fails
     */
    List<ViewDescription> getViewNameAndDescription(String tableName);

    /**
     * Creates or updates the CDS view of a table, as master data when the table list types it {@code M} and as
     * transactional otherwise (also for a table not in the list); see {@link #createView(String, TableType)}.
     *
     * @param tableName the SAP table name
     * @return the outcome SAP reports
     */
    ViewCreationDescription createView(String tableName);

    /**
     * The number of records of a table in SAP, counted by {@code ZGET_TABLE_RECORDS}.
     *
     * @param tableName the SAP table name
     * @param filter    the one condition the count is restricted to; {@code null} counts every record
     * @return the record count SAP exports as {@code RV_RECORDS}
     * @throws com.eadx.bol.odptokafka.common.exception.BolUpstreamErrorException when SAP answers the RFC call with an
     *         error
     */
    Long getRecords(String tableName, RecordCountFilter filter);

    /**
     * Creates or updates the CDS view of a table through SAP's {@code ZCREATE_CDS}; for {@link TableType#MASTER_DATA}
     * the call sets the master-data flag.
     *
     * @param tableName the SAP table name
     * @param tableType whether the view is created for master data or for transactional data
     * @return the view name SAP created, with the {@code $E} suffix of the extraction view, the table, SAP's message
     *         and the status read from it (created, updated or not modified)
     * @throws com.eadx.bol.odptokafka.common.exception.BolRuntimeException when the RFC call fails (the message names
     *                                                                     the table) or SAP's message
     *                                                                     is none of the three known outcomes (the
     *                                                                     message is SAP's)
     */
    ViewCreationDescription createView(String tableName, TableType tableType);

    /**
     * The SAP tables {@code ZGET_TABLE_NAMES} finds for a name, each with its name and short text.
     *
     * @param tableName the name passed to SAP as {@code IV_TAB}
     * @return the tables found; empty when SAP finds none
     * @throws com.eadx.bol.odptokafka.common.exception.BolRuntimeException when the RFC call fails
     */
    List<TableDescription> getTables(String tableName);
}
