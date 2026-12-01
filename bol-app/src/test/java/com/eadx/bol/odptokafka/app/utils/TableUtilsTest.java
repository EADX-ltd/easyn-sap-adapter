package com.eadx.bol.odptokafka.app.utils;

import com.eadx.bol.odptokafka.adapter.enums.SourceSystem;
import com.eadx.bol.odptokafka.adapter.odp.TableType;
import com.eadx.bol.odptokafka.adapter.table.TableDefinition;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * The S/4 table-name listing over the definitions it is handed.
 */
class TableUtilsTest {

    /** A test-only definition: only the table name and the source system matter here. */
    private record Definition(String getTableName, SourceSystem getSourceSystem) implements TableDefinition {

        @Override
        public String getTopicName() {
            return "topic-" + getTableName;
        }

        @Override
        public String getViewName() {
            return "VIEW_" + getTableName;
        }

        @Override
        public Class<?> getClassType() {
            return Object.class;
        }

        @Override
        public Class<?> getAvroClassType() {
            return Object.class;
        }

        @Override
        public TableType getTableType() {
            return TableType.TRANSACTIONAL;
        }
    }

    @Test
    @DisplayName("the S/4 table names leave out a CSV-sourced definition")
    void s4TableNamesLeaveOutCsvDefinitions() {
        List<Definition> definitions = List.of(
                new Definition("FIRST_S4", SourceSystem.S4),
                new Definition("FROM_CSV", SourceSystem.CSV),
                new Definition("SECOND_S4", SourceSystem.S4));

        assertEquals(List.of("FIRST_S4", "SECOND_S4"), TableUtils.s4TableNames(definitions),
                "S/4 table names in the order of the definitions");
    }

    @Test
    @DisplayName("no definition gives no S/4 table name")
    void noDefinitionGivesNoName() {
        assertEquals(List.of(), TableUtils.s4TableNames(List.of()), "S/4 table names of no definition");
    }
}
