package com.eadx.bol.odptokafka.app.replay;

import com.eadx.bol.odptokafka.adapter.service.base.OdpService;
import com.fasterxml.jackson.databind.JsonNode;
import com.sap.conn.jco.JCoFunction;
import org.apache.avro.Schema;
import org.apache.avro.specific.SpecificRecord;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.header.Header;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.function.Consumer;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The delta load of one recorded table, replayed and checked against the test's own reading of the recorded pages.
 * Assertion messages name tables, rows, functions and fields, never a value.
 */
final class OdpReplayVerifier {

    private static final Logger LOG = LoggerFactory.getLogger(OdpReplayVerifier.class);

    private static final int MAX_DIFFS = 20;
    private static final char KEY_SEPARATOR = '.';
    private static final char ESCAPE = '\\';

    private OdpReplayVerifier() {
    }

    /**
     * resetDelta, then loadBatches(D) (no wrapper queued, so loadInternal(D) under the table lock), as the slot
     * scheduler's delta operation runs it and the capture recorded it. {@code summary} may be null (a hand-written
     * recording such as the sample has none): the table is then the directory's name and the summary's checks are
     * skipped, a bounded replay is expected when no recorded FETCH answers {@code E_NO_MORE_DATA = X}; without
     * {@code records.ndjson} and without a summary the comparison with the recorded records is skipped.
     */
    static void verifyDelta(Path tableDir, JsonNode summary) throws Exception {
        verifyDelta(tableDir, summary, f -> {
        });
    }

    /** As {@link #verifyDelta(Path, JsonNode)}, with {@code afterFill} run on each function after it is filled from its record. */
    static void verifyDelta(Path tableDir, JsonNode summary, Consumer<JCoFunction> afterFill) throws Exception {
        String table = summary != null && summary.hasNonNull("table") ? summary.get("table").asText() : tableDir.getFileName().toString();
        List<JsonNode> recorded = OdpCallRecords.records(tableDir);
        verifyDelta(table, OdpCallRecords.calls(tableDir), summary, summary == null && recorded.isEmpty() ? null : recorded, afterFill);
    }

    /**
     * As {@link #verifyDelta(Path, JsonNode)} over {@code calls} held in memory (a variant of a recording) with no
     * summary and no recorded records.
     */
    static void verifyDelta(String table, List<OdpCallRecords.Call> calls) throws Exception {
        verifyDelta(table, calls, null, null, f -> {
        });
    }

    private static void verifyDelta(String table, List<OdpCallRecords.Call> calls, JsonNode summary, List<JsonNode> recorded,
            Consumer<JCoFunction> afterFill) throws Exception {
        List<Map<String, String>> rows = OdpCallRecords.rows(calls);
        ReplayOdpDataProvider replay = new ReplayOdpDataProvider(calls);
        replay.afterFill = afterFill;
        OdpReplayRig rig = OdpReplayRig.of(table, replay.provider(), OdpReplayRig.recordedPackageSize(calls));

        long t0 = System.nanoTime();
        rig.service().resetDelta();
        Long returned = rig.service().loadBatches(OdpService.ExtractionMode.D);
        long ms = (System.nanoTime() - t0) / 1_000_000;
        List<ProducerRecord<Object, Object>> sent = rig.template().sent;

        // L3-01
        assertTrue(rig.service().getError().isEmpty(), "table " + table + ": the load reports an error");
        if (summary != null) {
            assertEquals(summary.get("rows").asLong(), rows.size(), "table " + table + ": summary rows vs rows read from the pages");
        }
        assertEquals(Long.valueOf(rows.size()), returned, "table " + table + ": count returned by loadBatches vs rows in the pages");
        assertEquals(rows.size(), sent.size(), "table " + table + ": records produced vs rows in the pages");
        if (recorded != null) {
            assertEquals(recorded.size(), sent.size(), "table " + table + ": records produced vs records.ndjson");
        }
        // L3-06
        List<String> recordedOrder = calls.stream().map(OdpCallRecords.Call::function).toList();
        assertEquals(recordedOrder, replay.asked.stream().filter(s -> !s.endsWith("(bound)")).toList(),
                "table " + table + ": call order");
        assertEquals("RODPS_REPL_ODP_CLOSE", recordedOrder.get(recordedOrder.size() - 1), "table " + table + ": last call");
        boolean expectBounded = summary != null ? summary.get("truncatedByBound").asBoolean() : !endsWithNoMoreData(calls);
        assertEquals(expectBounded, replay.bounded, "table " + table + ": bounded");
        // L3-03
        assertTrue(replay.importMismatches.isEmpty(),
                () -> "table " + table + ": imports differ from the recorded ones: " + replay.importMismatches);
        // L3-02, L3-05 (delta half)
        List<String> diffs = new ArrayList<>();
        for (int i = 0; i < rows.size(); i++) {
            ProducerRecord<?, ?> r = sent.get(i);
            Map<String, String> row = rows.get(i);
            String at = "table " + table + " row " + i;
            if (!rig.topicName().equals(r.topic())) {
                diff(diffs, at + " topic vs the rig's table topic");
            }
            if (recorded != null && !recorded.get(i).get("topic").asText().equals(r.topic())) {
                diff(diffs, at + " topic vs records.ndjson");
            }
            Map<String, String> headers = headers(r);
            Set<String> expectedHeaders = "D".equals(row.get("ODQ_CHANGEMODE")) ? Set.of("FLAGS") : Set.of();
            if (!expectedHeaders.equals(headers.keySet())) {
                diff(diffs, at + " headers " + headers.keySet() + " vs expected " + expectedHeaders);
            }
            if (!keyMatches(String.valueOf(r.key()), row)) {
                diff(diffs, at + " key");
            }
            if (compareFields((SpecificRecord) r.value(), row, diffs, at) == 0) {
                diff(diffs, at + " no field compared");
            }
            if (recorded != null) {
                compareRecorded((SpecificRecord) r.value(), row, recorded.get(i), diffs, at);
            }
        }
        assertTrue(diffs.isEmpty(), () -> "records differ from the recorded pages: " + String.join("; ", diffs));
        LOG.info("RESULT table={} rows={} ms={}", table, rows.size(), ms);
    }

    /** A recorded FETCH answers {@code E_NO_MORE_DATA = X}; without one the load asks past the recording's last page. */
    private static boolean endsWithNoMoreData(List<OdpCallRecords.Call> calls) {
        return calls.stream().filter(c -> c.function().equals(OdpCallRecords.FETCH)).anyMatch(c -> {
            JsonNode flag = OdpCallRecords.param(c.json().get("export"), "E_NO_MORE_DATA");
            return flag != null && "X".equals(flag.asText());
        });
    }

    private static void diff(List<String> diffs, String what) {
        if (diffs.size() < MAX_DIFFS) {
            diffs.add(what);
        }
    }

    /**
     * Key rule independent of the code under test and of masking: the key is non-blank and splits on the key separator
     * into segments each of which is the value without trailing blanks of some non-ODQ_ field of the row (an all-digit value also
     * without its leading zeros, as SAP's numeric-text fields reach the record as numbers) or the configured client. A
     * value that itself holds the separator spans consecutive parts. Fields the page omits are initial, so empty.
     * <p>
     * Composite keys carry their parts escaped: inside a part {@code \.} is a literal separator and {@code \\} a
     * literal backslash, an unescaped separator splits. A null key part is written empty and matches an empty value.
     * A key without escapes reads as before.
     */
    static boolean keyMatches(String key, Map<String, String> row) {
        if (key == null || key.isBlank()) {
            return false;
        }
        Set<String> values = new HashSet<>();
        values.add(OdpReplayRig.CLIENT);
        row.forEach((k, v) -> {
            if (!k.startsWith("ODQ_")) {
                values.add(v == null ? "null" : v);
                if (v != null && v.matches("\\d+")) {
                    values.add(v.replaceFirst("^0+(?=.)", "")); // a numeric SAP value (NUMC) carried as a number
                }
            }
        });
        List<String> parts = keyParts(key);
        boolean[] reach = new boolean[parts.size() + 1];
        reach[0] = true;
        for (int i = 0; i < parts.size(); i++) {
            if (!reach[i]) {
                continue;
            }
            StringBuilder seg = new StringBuilder();
            for (int j = i; j < parts.size(); j++) {
                if (j > i) {
                    seg.append(KEY_SEPARATOR);
                }
                seg.append(parts.get(j));
                if (values.contains(seg.toString())) {
                    reach[j + 1] = true;
                }
            }
        }
        return reach[parts.size()];
    }

    /** Splits a key on unescaped separators and resolves the escapes. */
    private static List<String> keyParts(String key) {
        List<String> parts = new ArrayList<>();
        StringBuilder part = new StringBuilder();
        for (int i = 0; i < key.length(); i++) {
            char c = key.charAt(i);
            char next = i + 1 < key.length() ? key.charAt(i + 1) : 0;
            if (c == ESCAPE && (next == ESCAPE || next == KEY_SEPARATOR)) {
                part.append(next);
                i++;
            } else if (c == KEY_SEPARATOR) {
                parts.add(part.toString());
                part.setLength(0);
            } else {
                part.append(c);
            }
        }
        parts.add(part.toString());
        return parts;
    }

    /** Compares every string-typed Avro field whose name is the page field name, case ignored; returns how many. */
    static int compareFields(SpecificRecord sr, Map<String, String> row, List<String> diffs, String at) {
        int n = 0;
        for (Map.Entry<String, String> e : row.entrySet()) {
            if (e.getKey().startsWith("ODQ_")) {
                continue;
            }
            Schema.Field f = field(sr.getSchema(), e.getKey());
            if (f == null || !isString(f.schema())) {
                continue;
            }
            Object act = sr.get(f.pos());
            String a = act == null ? null : act.toString();
            String x = e.getValue();
            boolean same = Objects.equals(a, x) || ((x == null || x.isEmpty()) && (a == null || a.isEmpty()));
            if (!same) {
                diff(diffs, at + " field " + e.getKey());
            }
            n++;
        }
        return n;
    }

    /**
     * Compares the same string-typed Avro fields as {@link #compareFields} with the recorded record of the row (its
     * {@code valueJsonText}); a {@code {"string": …}} union wrapper is unwrapped, an absent or JSON-null field reads
     * as null, and null equals empty as there. The key is not compared: the rig's client differs from the captured one.
     */
    static void compareRecorded(SpecificRecord sr, Map<String, String> row, JsonNode recorded, List<String> diffs,
            String at) throws Exception {
        JsonNode value = OdpCallRecords.JSON.readTree(recorded.get("valueJsonText").asText());
        for (String name : row.keySet()) {
            if (name.startsWith("ODQ_")) {
                continue;
            }
            Schema.Field f = field(sr.getSchema(), name);
            if (f == null || !isString(f.schema())) {
                continue;
            }
            JsonNode node = value.get(f.name());
            if (node != null && node.isObject() && node.has("string")) {
                node = node.get("string");
            }
            String x = node == null || node.isNull() ? null : node.asText();
            Object act = sr.get(f.pos());
            String a = act == null ? null : act.toString();
            boolean same = Objects.equals(a, x) || ((x == null || x.isEmpty()) && (a == null || a.isEmpty()));
            if (!same) {
                diff(diffs, at + " field " + name + " vs records.ndjson");
            }
        }
    }

    /** The field named {@code name}: its lower-cased form first, else any case. */
    static Schema.Field field(Schema schema, String name) {
        Schema.Field f = schema.getField(name.toLowerCase(Locale.ROOT));
        if (f != null) {
            return f;
        }
        return schema.getFields().stream().filter(x -> x.name().equalsIgnoreCase(name)).findFirst().orElse(null);
    }

    static boolean isString(Schema s) {
        if (s.getType() == Schema.Type.STRING) {
            return true;
        }
        return s.getType() == Schema.Type.UNION
                && s.getTypes().stream().anyMatch(t -> t.getType() == Schema.Type.STRING)
                && s.getTypes().stream().allMatch(t -> t.getType() == Schema.Type.STRING || t.getType() == Schema.Type.NULL);
    }

    static Map<String, String> headers(ProducerRecord<?, ?> r) {
        Map<String, String> m = new LinkedHashMap<>();
        for (Header h : r.headers()) {
            m.put(h.key(), h.value() == null ? null : new String(h.value(), StandardCharsets.UTF_8));
        }
        return m;
    }
}
