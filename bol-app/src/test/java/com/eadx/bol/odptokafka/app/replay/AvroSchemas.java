package com.eadx.bol.odptokafka.app.replay;

import org.apache.avro.Schema;

/** Avro schema helpers of the replay tests that read the record schemas. */
final class AvroSchemas {

    private AvroSchemas() {
    }

    /**
     * The non-null branch of a nullable union, or {@code s} itself when it is not a union.
     *
     * @param s a field schema, a union with {@code null} or a plain schema
     * @return the branch that is not {@code null}, or {@code s}
     */
    static Schema nonNull(Schema s) {
        if (s.getType() != Schema.Type.UNION) {
            return s;
        }
        return s.getTypes().stream().filter(x -> x.getType() != Schema.Type.NULL).findFirst().orElseThrow();
    }
}
