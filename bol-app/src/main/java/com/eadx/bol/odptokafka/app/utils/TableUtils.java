package com.eadx.bol.odptokafka.app.utils;

import com.eadx.bol.odptokafka.adapter.enums.SourceSystem;
import com.eadx.bol.odptokafka.adapter.table.TableDefinition;

import java.util.Collection;
import java.util.List;

/**
 * Table-name lookups over the table definitions the catalog holds.
 */
public final class TableUtils {

    private TableUtils() {
    }

    /**
     * Lists the tables among the definitions whose source system is S/4.
     *
     * @param definitions the table definitions to filter, as the table catalog lists them
     * @return the table names of the S/4 definitions, in the order of {@code definitions}; empty when there are
     *         none
     */
    public static List<String> s4TableNames(Collection<? extends TableDefinition> definitions) {
        return definitions.stream()
                .filter(definition -> SourceSystem.S4 == definition.getSourceSystem())
                .map(TableDefinition::getTableName)
                .toList();
    }
}
