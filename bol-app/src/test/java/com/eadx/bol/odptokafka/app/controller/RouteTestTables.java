package com.eadx.bol.odptokafka.app.controller;

import com.eadx.bol.odptokafka.adapter.enums.SourceSystem;
import com.eadx.bol.odptokafka.adapter.odp.TableType;
import com.eadx.bol.odptokafka.adapter.sample.CSALESORGANIZATIONDEX;
import com.eadx.bol.odptokafka.adapter.sample.SalesOrganizationDex;
import com.eadx.bol.odptokafka.adapter.table.TableDefinition;

/**
 * Test-only tables of the controller slice, catalogued next to the sample table for the roles the sample cannot
 * play alone. A table here has the sample's row shape unless its role needs another one; none exists in SAP.
 */
enum RouteTestTables implements TableDefinition {

    /** A second served table beside the sample, whose SAP view name has the {@code $E} suffix of extraction views. */
    SECOND("ZROUTE_SECOND", "ZROUTE_SECOND$E", "route-test-second", SalesOrganizationDex.class),
    /** A producer-only table whose rows carry SAP dates and a SAP integer ({@link RouteDatedRow}). */
    DATED("ZROUTE_DATED", "ZROUTE_DATED$E", "route-test-dated", RouteDatedRow.class),
    /** A producer-only table whose rows carry one SAP flag ({@link RouteFlaggedRow}). */
    FLAGGED("ZROUTE_FLAGGED", "ZROUTE_FLAGGED$E", "route-test-flagged", RouteFlaggedRow.class);

    private final String tableName;
    private final String viewName;
    private final String topicName;
    private final Class<?> classType;

    RouteTestTables(String tableName, String viewName, String topicName, Class<?> classType) {
        this.tableName = tableName;
        this.viewName = viewName;
        this.topicName = topicName;
        this.classType = classType;
    }

    @Override
    public String getTableName() {
        return tableName;
    }

    @Override
    public String getTopicName() {
        return topicName;
    }

    @Override
    public String getViewName() {
        return viewName;
    }

    @Override
    public Class<?> getClassType() {
        return classType;
    }

    /** The sample's Avro class for every table: the slice's producers of these tables are doubles. */
    @Override
    public Class<?> getAvroClassType() {
        return CSALESORGANIZATIONDEX.class;
    }

    @Override
    public SourceSystem getSourceSystem() {
        return SourceSystem.S4;
    }

    @Override
    public TableType getTableType() {
        return TableType.MASTER_DATA;
    }
}
