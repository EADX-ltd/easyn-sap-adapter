package com.eadx.bol.odptokafka.common.kafka;

/**
 * A flag a producer sets on a table-topic record, carried by name in the header {@link TableTopicHeaders#FLAGS}.
 */
public enum RecordFlag {

    /** The record is the full last image of a deleted row, not a tombstone. */
    DELETED
}
