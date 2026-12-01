package com.eadx.bol.odptokafka.app.replay;

import com.fasterxml.jackson.databind.JsonNode;
import com.sap.conn.jco.JCo;
import com.sap.conn.jco.JCoFunction;
import com.sap.conn.jco.JCoListMetaData;
import com.sap.conn.jco.JCoMetaData;
import com.sap.conn.jco.JCoRecord;
import com.sap.conn.jco.JCoRecordMetaData;
import com.sap.conn.jco.JCoTable;

import java.util.Base64;

/** Real JCo function objects rebuilt from the metadata of a call record, and filled with its recorded values. */
final class ReplayJcoFunctions {

    private ReplayJcoFunctions() {
    }

    static JCoFunction build(OdpCallRecords.Call c) throws Exception {
        JsonNode j = c.json();
        return JCo.createFunctionTemplate(c.function(),
                list(j.get("import"), "I", JCoListMetaData.IMPORT_PARAMETER | JCoListMetaData.OPTIONAL_PARAMETER),
                list(j.get("export"), "E", JCoListMetaData.EXPORT_PARAMETER),
                list(j.get("changing"), "C", JCoListMetaData.CHANGING_PARAMETER),
                list(j.get("tables"), "T", JCoListMetaData.OPTIONAL_PARAMETER), null).getFunction();
    }

    static int type(String s) throws Exception {
        return JCoMetaData.class.getField("TYPE_" + s).getInt(null);
    }

    static JCoListMetaData list(JsonNode pl, String name, int flags) throws Exception {
        if (pl == null || pl.isNull()) {
            return null;
        }
        JCoListMetaData lm = JCo.createListMetaData(name);
        for (JsonNode m : pl.get("meta")) {
            int t = type(m.get("type").asText());
            if (m.has("fields")) {
                lm.add(m.get("name").asText(), t, record(m), flags);
            } else {
                lm.add(m.get("name").asText(), t, m.get("byteLength").asInt(), m.get("unicodeByteLength").asInt(),
                        m.get("decimals").asInt(), null, null, flags, null, null);
            }
        }
        lm.lock();
        return lm;
    }

    static JCoRecordMetaData record(JsonNode m) throws Exception {
        String tn = m.get("recordTypeName").asText();
        JCoRecordMetaData rm = JCo.createRecordMetaData(tn.isEmpty() ? "REC" : tn);
        int o1 = 0;
        int o2 = 0;
        for (JsonNode f : m.get("fields")) {
            int t = type(f.get("type").asText());
            int b1 = f.get("byteLength").asInt();
            int b2 = f.get("unicodeByteLength").asInt();
            String name = f.get("name").asText();
            if (f.has("fields")) {
                rm.add(name, t, o1, o2, record(f));
            } else {
                rm.add(name, t, b1, o1, b2, o2, f.get("decimals").asInt(), null, null, null);
            }
            o1 += b1;
            o2 += b2;
        }
        rm.setRecordLength(o1, o2);
        rm.lock();
        return rm;
    }

    static void fill(JCoRecord r, JsonNode pl) {
        if (r == null || pl == null || pl.isNull()) {
            return;
        }
        values(r, pl.get("values"), pl.get("meta"));
    }

    static void values(JCoRecord r, JsonNode vals, JsonNode meta) {
        for (int i = 0; i < meta.size(); i++) {
            JsonNode m = meta.get(i);
            JsonNode v = vals.get(i);
            String t = m.get("type").asText();
            if (t.equals("TABLE")) {
                JCoTable tb = r.getTable(i);
                for (JsonNode row : v) {
                    tb.appendRow();
                    values(tb, row, m.get("fields"));
                }
            } else if (t.equals("STRUCTURE")) {
                values(r.getStructure(i), v, m.get("fields"));
            } else if (v.isNull()) {
                continue;
            } else if (t.equals("BYTE") || t.equals("XSTRING")) {
                r.setValue(i, Base64.getDecoder().decode(v.asText()));
            } else {
                r.setValue(i, v.asText());
            }
        }
    }
}
