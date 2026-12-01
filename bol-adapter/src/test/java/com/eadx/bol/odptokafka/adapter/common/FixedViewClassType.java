package com.eadx.bol.odptokafka.adapter.common;

import com.eadx.bol.odptokafka.adapter.enums.SourceSystem;
import com.eadx.bol.odptokafka.adapter.odp.TableType;
import com.eadx.bol.odptokafka.adapter.table.TableDefinition;

/**
 * A table's naming as a producer test states it: the table and topic names are given, the view name is the table
 * name, the class and Avro class types are {@link Object}, the source is S/4 and the table transactional. A
 * hand-written fake of {@link TableDefinition} instead of a mock.
 *
 * @param tableName the table name the fake answers
 * @param topicName the topic name the fake answers
 */
public record FixedViewClassType(String tableName, String topicName) implements TableDefinition {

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
        return tableName;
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
    public SourceSystem getSourceSystem() {
        return SourceSystem.S4;
    }

    @Override
    public TableType getTableType() {
        return TableType.TRANSACTIONAL;
    }
}
