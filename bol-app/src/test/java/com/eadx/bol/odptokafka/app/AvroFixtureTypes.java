package com.eadx.bol.odptokafka.app;

import com.fasterxml.jackson.databind.JsonNode;
import org.apache.avro.LogicalType;
import org.apache.avro.Schema;

import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalTime;
import java.util.List;

/**
 * Reads Avro field types for the tests that fill a table's Avro records from JSON: the type key of a field schema
 * (Avro type plus logical type, the union with null unwrapped, e.g. {@code int/date}), the Java value Avro's specific
 * classes hold for that type (Avro specification, logical types), and the capitalised class-name stem per-table
 * classes share.
 */
public final class AvroFixtureTypes {

    private AvroFixtureTypes() {
    }

    /** Avro type plus logical type, the union with null unwrapped, e.g. {@code int/date}. */
    public static String typeKey(Schema schema) {
        Schema s = schema;
        if (s.getType() == Schema.Type.UNION) {
            List<Schema> nonNull = s.getTypes().stream().filter(t -> t.getType() != Schema.Type.NULL).toList();
            if (nonNull.size() == 1) {
                s = nonNull.get(0);
            }
        }
        LogicalType logical = s.getLogicalType();
        return s.getType().getName() + (logical != null ? "/" + logical.getName() : "");
    }

    /**
     * The Java value Avro's specific classes hold for the type (Avro specification, logical types); null for a type
     * this conversion does not cover.
     */
    public static Object toJava(String type, JsonNode node) {
        return switch (type) {
            case "string" -> node.asText();
            case "int" -> node.asInt();
            case "long" -> node.asLong();
            case "double" -> node.asDouble();
            case "float" -> (float) node.asDouble();
            case "boolean" -> node.asBoolean();
            case "int/date" -> LocalDate.parse(node.asText());
            case "int/time-millis" -> LocalTime.parse(node.asText());
            case "long/timestamp-millis" -> Instant.parse(node.asText());
            default -> null;
        };
    }

    /** The text with its first character upper-cased. */
    public static String capitalize(String s) {
        return Character.toUpperCase(s.charAt(0)) + s.substring(1);
    }
}
