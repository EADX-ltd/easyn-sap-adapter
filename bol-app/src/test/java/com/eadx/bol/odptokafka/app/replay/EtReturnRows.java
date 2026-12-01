package com.eadx.bol.odptokafka.app.replay;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import com.fasterxml.jackson.databind.node.ObjectNode;

import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The replay tests' own reading of the {@code ET_RETURN} rows of a recorded ODP call, independent of the product's
 * check: every row in the order of the recorded fields, the E and A rows among them and the first recorded call of a
 * function. It also writes the in-memory variants of a recording these tests replay: a call with stated
 * {@code ET_RETURN} rows appended, the FETCH split into two pages, the FETCH emptied.
 */
final class EtReturnRows {

    /** One {@code ET_RETURN} row of a recorded call: SAP's message type, class, number and text. */
    record SapMessage(String type, String id, String number, String message) {
    }

    private EtReturnRows() {
    }

    static List<SapMessage> errorRows(OdpCallRecords.Call call) {
        return etReturn(call).stream().filter(m -> "E".equalsIgnoreCase(m.type()) || "A".equalsIgnoreCase(m.type())).toList();
    }

    static List<SapMessage> etReturn(OdpCallRecords.Call call) {
        JsonNode tables = call.json().get("tables");
        int at = etReturnAt(call);
        List<String> fields = new ArrayList<>();
        tables.get("meta").get(at).get("fields").forEach(f -> fields.add(f.get("name").asText()));
        List<SapMessage> out = new ArrayList<>();
        for (JsonNode row : tables.get("values").get(at)) {
            out.add(new SapMessage(cell(row, fields, "TYPE"), cell(row, fields, "ID"),
                    cell(row, fields, "NUMBER"), cell(row, fields, "MESSAGE")));
        }
        return out;
    }

    static String cell(JsonNode row, List<String> fields, String field) {
        int at = fields.indexOf(field);
        if (at < 0) {
            throw new AssertionError("ET_RETURN has no field " + field);
        }
        JsonNode v = row.get(at);
        return v == null || v.isNull() ? "" : v.asText().trim();
    }

    static OdpCallRecords.Call first(List<OdpCallRecords.Call> calls, String function, String table) {
        return calls.stream().filter(c -> c.function().equals(function)).findFirst()
                .orElseThrow(() -> new AssertionError("table " + table + " has no " + function + " record"));
    }

    /**
     * {@code calls} with the first call of {@code function} replaced by a copy whose {@code ET_RETURN} ends with
     * {@code rows}; the fields a row does not state are left unset.
     */
    static List<OdpCallRecords.Call> withEtReturnRows(List<OdpCallRecords.Call> calls, String function, SapMessage... rows) {
        OdpCallRecords.Call call = first(calls, function, "recording");
        ObjectNode json = call.json().deepCopy();
        int at = etReturnAt(call);
        JsonNode fields = json.get("tables").get("meta").get(at).get("fields");
        ArrayNode values = (ArrayNode) json.get("tables").get("values").get(at);
        for (SapMessage m : rows) {
            ArrayNode row = values.addArray();
            for (JsonNode f : fields) {
                switch (f.get("name").asText()) {
                    case "TYPE" -> row.add(m.type());
                    case "ID" -> row.add(m.id());
                    case "NUMBER" -> row.add(m.number());
                    case "MESSAGE" -> row.add(m.message());
                    default -> row.addNull();
                }
            }
        }
        List<OdpCallRecords.Call> out = new ArrayList<>(calls);
        out.set(calls.indexOf(call), new OdpCallRecords.Call(call.seq(), call.function(), json));
        return out;
    }

    /**
     * {@code calls} with their one data FETCH split into two pages that SAP marks as not the last: the first row on the
     * first page, the other rows on the second. The replay answers the FETCH after them with no more data.
     */
    static List<OdpCallRecords.Call> withTwoFetchPages(List<OdpCallRecords.Call> calls) {
        OdpCallRecords.Call fetch = first(calls, OdpCallRecords.FETCH, "recording");
        ArrayNode rows = (ArrayNode) OdpCallRecords.param(fetch.json().get("export"), "ET_DATA_SET");
        assertTrue(rows.size() >= 2, "recording " + OdpCallRecords.FETCH + " ET_DATA_SET holds fewer than two rows");
        List<OdpCallRecords.Call> out = new ArrayList<>(calls);
        int at = calls.indexOf(fetch);
        out.set(at, withDataSet(fetch, fetch.seq(), rows, 0, 1));
        out.add(at + 1, withDataSet(fetch, fetch.seq(), rows, 1, rows.size()));
        return out;
    }

    /** {@code calls} with every FETCH page emptied: the load SAP answers with no row. */
    static List<OdpCallRecords.Call> withEmptyFetch(List<OdpCallRecords.Call> calls) {
        List<OdpCallRecords.Call> out = new ArrayList<>();
        for (OdpCallRecords.Call c : calls) {
            out.add(c.function().equals(OdpCallRecords.FETCH) ? withDataSet(c, c.seq(), JsonNodeFactory.instance.arrayNode(), 0, 0) : c);
        }
        return out;
    }

    private static OdpCallRecords.Call withDataSet(OdpCallRecords.Call fetch, int seq, ArrayNode rows, int from, int to) {
        ObjectNode json = fetch.json().deepCopy();
        ArrayNode page = (ArrayNode) OdpCallRecords.param(json.get("export"), "ET_DATA_SET");
        page.removeAll();
        for (int i = from; i < to; i++) {
            page.add(rows.get(i).deepCopy());
        }
        return new OdpCallRecords.Call(seq, fetch.function(), json);
    }

    private static int etReturnAt(OdpCallRecords.Call call) {
        JsonNode meta = call.json().get("tables").get("meta");
        for (int i = 0; i < meta.size(); i++) {
            if (meta.get(i).get("name").asText().equals("ET_RETURN")) {
                return i;
            }
        }
        throw new AssertionError("call " + call.function() + " has no ET_RETURN table");
    }
}
