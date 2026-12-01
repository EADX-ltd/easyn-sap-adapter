package com.eadx.bol.odptokafka.common.kafka;

import java.util.Locale;

/**
 * The naming rule of a table topic: {@code CPT_<AvroRecord>[_<VERSION>]}, the {@link #PREFIX}, the Avro record name
 * of the table and, when the table has a version, an underscore and the version in upper case. The one place the rule
 * lives; every table-topic name is built through {@link #of(String, String)}.
 */
public final class TableTopicName {
    private TableTopicName() {}

    /** Prefix of every table topic, followed by the Avro record name of the table. */
    public static final String PREFIX = "CPT_";

    /**
     * Builds the topic name of a table.
     *
     * @param avroRecordName the Avro record name of the table, appended as given after {@link #PREFIX}
     * @param version the version of the table; upper-cased with {@link Locale#ROOT} and appended after an underscore,
     *     or, when {@code null} or blank, left out so that the name ends with the record name
     * @return {@code CPT_<avroRecordName>} or {@code CPT_<avroRecordName>_<VERSION>}
     */
    public static String of(String avroRecordName, String version) {
        if (version == null || version.isBlank()) {
            return PREFIX + avroRecordName;
        }
        return PREFIX + avroRecordName + "_" + version.toUpperCase(Locale.ROOT);
    }
}
