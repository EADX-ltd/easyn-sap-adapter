package com.eadx.bol.odptokafka.common.kafka;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.EnumSet;
import java.util.Iterator;
import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.header.Headers;
import org.apache.kafka.common.header.internals.RecordHeader;

/**
 * Writes and reads the headers of a table-topic record: {@link #FLAGS} holds the names of the record's
 * {@link RecordFlag}s as a comma-separated list, {@link #LOAD_ID} the load id as decimal text, both UTF-8.
 */
@Slf4j
public final class TableTopicHeaders {

    /** Name of the header holding the record's flags as a comma-separated list of {@link RecordFlag} names. */
    public static final String FLAGS = "FLAGS";

    /** Name of the optional header holding the load id as decimal text. */
    public static final String LOAD_ID = "load_id";

    private TableTopicHeaders() {
    }

    /**
     * Builds the headers of one record: {@link #FLAGS} for a non-empty flag set, then {@link #LOAD_ID} for a
     * non-null load id.
     * @param flags the record's flags; {@code null} or empty writes no {@link #FLAGS} header
     * @param loadId the load id; {@code null} writes no {@link #LOAD_ID} header
     * @return the headers, in that order; empty when neither is written
     */
    public static List<Header> of(Set<RecordFlag> flags, Long loadId) {
        List<Header> headers = new ArrayList<>(2);
        if (flags != null && !flags.isEmpty()) {
            headers.add(new RecordHeader(FLAGS, encode(flags).getBytes(StandardCharsets.UTF_8)));
        }
        if (loadId != null) {
            headers.add(new RecordHeader(LOAD_ID, loadId.toString().getBytes(StandardCharsets.UTF_8)));
        }
        return headers;
    }

    /**
     * Reads the flags from the first {@link #FLAGS} header; an unknown flag name is dropped and logged once at WARN.
     * @param headers the record's headers, may be {@code null}
     * @return the known flags; empty when the header is absent or has no value
     */
    public static EnumSet<RecordFlag> readFlags(Headers headers) {
        Header header = first(headers, FLAGS);
        if (header == null || header.value() == null) {
            return EnumSet.noneOf(RecordFlag.class);
        }
        return decode(new String(header.value(), StandardCharsets.UTF_8));
    }

    /**
     * Reads the load id from the first {@link #LOAD_ID} header.
     * @param headers the record's headers, may be {@code null}
     * @return the load id; {@code null} when the header is absent or has no value
     */
    public static Long readLoadId(Headers headers) {
        Header header = first(headers, LOAD_ID);
        if (header == null || header.value() == null) {
            return null;
        }
        return Long.valueOf(new String(header.value(), StandardCharsets.UTF_8).trim());
    }

    private static Header first(Headers headers, String key) {
        if (headers == null) {
            return null;
        }
        Iterator<Header> matching = headers.headers(key).iterator();
        return matching.hasNext() ? matching.next() : null;
    }

    private static String encode(Set<RecordFlag> flags) {
        return flags.stream().map(Enum::name).collect(Collectors.joining(","));
    }

    private static EnumSet<RecordFlag> decode(String text) {
        EnumSet<RecordFlag> flags = EnumSet.noneOf(RecordFlag.class);
        if (text.isEmpty()) {
            return flags;
        }
        for (String name : text.split(",")) {
            try {
                flags.add(RecordFlag.valueOf(name.trim()));
            } catch (IllegalArgumentException e) {
                log.warn("Unknown Kafka header flag {} ignored", name.trim());
            }
        }
        return flags;
    }
}
