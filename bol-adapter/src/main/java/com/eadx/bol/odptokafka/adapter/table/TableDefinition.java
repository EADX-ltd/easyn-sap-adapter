package com.eadx.bol.odptokafka.adapter.table;

import com.eadx.bol.odptokafka.adapter.common.ViewClassTypeAware;
import com.eadx.bol.odptokafka.adapter.enums.SourceSystem;
import com.eadx.bol.odptokafka.adapter.odp.TableType;

/**
 * Everything the product knows about one table: its table name, view name, table-topic name and DTO class (from
 * {@link ViewClassTypeAware}), its Avro class, the system its records come from and whether it is master data. Each
 * table's producer exposes its definition.
 */
public interface TableDefinition extends ViewClassTypeAware {

    /**
     * The Avro record class the table's records are sent as.
     *
     * @return the Avro class
     */
    Class<?> getAvroClassType();

    /**
     * Where the table's records come from: ODP for an S/4 table, CSV import for an external view.
     *
     * @return the source system
     */
    SourceSystem getSourceSystem();

    /**
     * Whether the table is master data or transactional data, as its table-list entry states it; a CSV view is
     * transactional.
     *
     * @return the table type
     */
    TableType getTableType();
}
