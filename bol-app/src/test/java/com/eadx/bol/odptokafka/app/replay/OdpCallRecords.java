package com.eadx.bol.odptokafka.app.replay;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;
import java.util.zip.GZIPInputStream;

/**
 * The recorded SAP answers of one table as the capture wrote them: {@code NNNN-RODPS_REPL_ODP_*.json} call records
 * (plain in the Fixtures, gzipped in a Capture), {@code summary.json} and {@code records.ndjson}. Holds the test's own,
 * independent reading of the recorded pages.
 */
public final class OdpCallRecords {

    static final ObjectMapper JSON = new ObjectMapper();
    static final String FETCH = "RODPS_REPL_ODP_FETCH_COLUMN";

    /** One recorded JCo call: its sequence number in the directory, the function module name and the recorded JSON. */
    public record Call(int seq, String function, JsonNode json) {
    }

    private OdpCallRecords() {
    }

    /** The call records of one table directory, in recorded order. */
    public static List<Call> calls(Path dir) throws IOException {
        try (Stream<Path> s = Files.list(dir)) {
            List<Path> files = s.filter(p -> p.getFileName().toString().matches("\\d{4}-RODPS_REPL_ODP_\\w+\\.json(\\.gz)?"))
                    .sorted().toList();
            List<Call> out = new ArrayList<>();
            for (Path f : files) {
                JsonNode j = read(f);
                out.add(new Call(j.get("seq").asInt(), j.get("function").asText(), j));
            }
            return out;
        }
    }

    /** Opens the raw byte stream of a record file; the seam through which a test sees the stream closed. */
    @FunctionalInterface
    interface RawOpener {
        InputStream open(Path f) throws IOException;
    }

    public static JsonNode read(Path f) throws IOException {
        return read(f, Files::newInputStream);
    }

    /** Reads one record file, plain or gzipped, through {@code raw}, and closes the stream it opened. */
    static JsonNode read(Path f, RawOpener raw) throws IOException {
        try (InputStream in = open(f, raw)) {
            return JSON.readTree(in);
        }
    }

    private static InputStream open(Path f) throws IOException {
        return open(f, Files::newInputStream);
    }

    private static InputStream open(Path f, RawOpener raw) throws IOException {
        InputStream in = raw.open(f);
        if (!f.getFileName().toString().endsWith(".gz")) {
            return in;
        }
        try {
            return new GZIPInputStream(in);
        } catch (IOException e) {
            try {
                in.close();
            } catch (IOException closeFailure) {
                e.addSuppressed(closeFailure);
            }
            throw new IOException("not a gzip file: " + f, e);
        }
    }

    /** The value of the parameter {@code name} in a recorded parameter list {@code {meta, values}}, or null. */
    static JsonNode param(JsonNode list, String name) {
        if (list == null || list.isNull()) {
            return null;
        }
        JsonNode meta = list.get("meta");
        for (int i = 0; i < meta.size(); i++) {
            if (meta.get(i).get("name").asText().equals(name)) {
                return list.get("values").get(i);
            }
        }
        return null;
    }

    /**
     * Independent reading of the FETCH pages: one map FIELDNAME to VALUE without trailing blanks per
     * row (SAP pads on the right only, a leading blank is data), ODQ_* columns included; a
     * projection column without a cell in the row is SAP's initial value and reads as empty.
     */
    public static List<Map<String, String>> rows(List<Call> calls) {
        List<Map<String, String>> out = new ArrayList<>();
        for (Call c : calls) {
            if (!c.function().equals(FETCH)) {
                continue;
            }
            JsonNode ex = c.json().get("export");
            if ("X".equals(param(ex, "E_NO_MORE_DATA").asText())) {
                continue;
            }
            JsonNode projection = param(c.json().get("tables"), "ET_PROJECTION");
            for (JsonNode row : param(ex, "ET_DATA_SET")) {
                Map<String, String> m = new LinkedHashMap<>();
                for (JsonNode column : projection) {
                    m.put(column.get(0).asText().trim(), ""); // the page omits cells holding SAP's initial value
                }
                for (JsonNode cell : row.get(0)) {
                    int col = Integer.parseInt(cell.get(0).asText().trim());
                    String v = cell.get(1).isNull() ? null : cell.get(1).asText().stripTrailing();
                    m.put(projection.get(col - 1).get(0).asText().trim(), v);
                }
                out.add(m);
            }
        }
        return out;
    }

    /** The records the capture saw on Kafka for this table ({@code records.ndjson} or {@code records.ndjson.gz}). */
    static List<JsonNode> records(Path dir) throws IOException {
        Path f = Files.exists(dir.resolve("records.ndjson")) ? dir.resolve("records.ndjson") : dir.resolve("records.ndjson.gz");
        if (!Files.exists(f)) {
            return List.of();
        }
        List<JsonNode> out = new ArrayList<>();
        try (BufferedReader br = new BufferedReader(new InputStreamReader(open(f), StandardCharsets.UTF_8))) {
            String line;
            while ((line = br.readLine()) != null) {
                if (!line.isBlank()) {
                    out.add(JSON.readTree(line));
                }
            }
        }
        return out;
    }

    /**
     * The index of tables under an ODP root: {@code index.json} when present (a Capture), else one entry per
     * sub-directory holding {@code summary.json} (the Fixtures). Table name to its summary, in name order.
     */
    public static Map<String, JsonNode> index(Path odpRoot) throws IOException {
        Map<String, JsonNode> out = new java.util.TreeMap<>();
        Path idx = odpRoot.resolve("index.json");
        if (Files.exists(idx)) {
            JsonNode j = read(idx);
            for (Iterator<String> it = j.fieldNames(); it.hasNext(); ) {
                String t = it.next();
                out.put(t, j.get(t));
            }
            return out;
        }
        try (Stream<Path> s = Files.list(odpRoot)) {
            for (Path d : s.filter(p -> Files.isRegularFile(p.resolve("summary.json"))).toList()) {
                out.put(d.getFileName().toString(), read(d.resolve("summary.json")));
            }
        }
        return out;
    }
}
