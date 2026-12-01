package com.eadx.bol.odptokafka.app.replay;

import com.eadx.bol.odptokafka.adapter.odp.OdpDataProvider;
import com.fasterxml.jackson.databind.JsonNode;
import com.sap.conn.jco.JCoException;
import com.sap.conn.jco.JCoFunction;
import com.sap.conn.jco.JCoParameterList;
import com.sap.conn.jco.JCoRepository;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.function.Consumer;

/**
 * The seam: an {@link OdpDataProvider} that serves one table's recorded calls in order. Its repository hands out real
 * JCo functions rebuilt from the recorded metadata; {@code execute} records which function the load called, compares
 * the value imports the load set against the recorded imports and fills exports, changing and tables from the record.
 */
public final class ReplayOdpDataProvider {

    private final List<OdpCallRecords.Call> calls;
    private int next;
    /** The load asked for a FETCH after the record's last page: a Capture cut by its bound, answered with no more data. */
    boolean bounded;
    public final List<String> asked = new ArrayList<>();
    final List<String> importMismatches = new ArrayList<>();
    /** When set, {@code I_EXTRACTION_MODE} must equal this instead of the recorded value. */
    String allowedModeOverride;
    /** Runs on a function after it is filled from its record. */
    public Consumer<JCoFunction> afterFill = f -> {
    };

    public ReplayOdpDataProvider(List<OdpCallRecords.Call> calls) {
        this.calls = calls;
    }

    /**
     * Makes every later call check {@code I_EXTRACTION_MODE} against {@code mode} instead of the recorded value.
     *
     * @param mode the extraction mode the load must ask for, {@code null} for the recorded one
     */
    public void setAllowedModeOverride(String mode) {
        this.allowedModeOverride = mode;
    }

    /**
     * The function-module inputs that differed from the recorded ones so far.
     *
     * @return one {@code function.parameter} entry per differing input, in call order
     */
    public List<String> importMismatches() {
        return List.copyOf(importMismatches);
    }

    public OdpDataProvider provider() {
        return (OdpDataProvider) Proxy.newProxyInstance(getClass().getClassLoader(), new Class<?>[]{OdpDataProvider.class},
                (px, m, a) -> switch (m.getName()) {
                    case "getDestination" -> ReplayDestination.destination();
                    case "getJCoRepository" -> repository();
                    case "initConnection", "setDestinationDataEventListener" -> null;
                    case "supportsEvents" -> false;
                    case "getDestinationProperties" -> null;
                    case "toString" -> "ReplayOdpDataProvider";
                    case "hashCode" -> System.identityHashCode(px);
                    case "equals" -> px == a[0];
                    default -> throw new UnsupportedOperationException(m.getName());
                });
    }

    private JCoRepository repository() {
        return (JCoRepository) Proxy.newProxyInstance(getClass().getClassLoader(), new Class<?>[]{JCoRepository.class},
                (px, m, a) -> {
                    if (m.getName().equals("getFunction")) {
                        return function((String) a[0]);
                    }
                    throw new UnsupportedOperationException("JCoRepository." + m.getName());
                });
    }

    private JCoFunction function(String name) throws Exception {
        OdpCallRecords.Call c = next < calls.size() ? calls.get(next) : null;
        boolean synthetic = false;
        if (c == null || !c.function().equals(name)) {
            // a table cut by the capture's bound: the capture answered the next FETCH locally with E_NO_MORE_DATA=X
            if (name.equals(OdpCallRecords.FETCH) && c != null && c.function().equals("RODPS_REPL_ODP_CLOSE")) {
                c = calls.stream().filter(x -> x.function().equals(name)).reduce((x, y) -> y).orElseThrow();
                synthetic = true;
            } else {
                throw new AssertionError("the load asked " + name + " where the record has "
                        + (c == null ? "no more calls" : c.function()));
            }
        }
        final OdpCallRecords.Call rec = c;
        final boolean syn = synthetic;
        JCoFunction real = ReplayJcoFunctions.build(rec);
        return (JCoFunction) Proxy.newProxyInstance(getClass().getClassLoader(), new Class<?>[]{JCoFunction.class},
                (px, m, a) -> {
                    if (!m.getName().equals("execute")) {
                        try {
                            return m.invoke(real, a);
                        } catch (InvocationTargetException e) {
                            throw e.getCause();
                        }
                    }
                    asked.add(name + (syn ? " (bound)" : ""));
                    if (syn) {
                        real.getExportParameterList().setValue("E_NO_MORE_DATA", "X");
                        bounded = true;
                        return null;
                    }
                    next++;
                    compareImports(rec, real);
                    if (!rec.json().get("error").isNull()) {
                        throw new JCoException(JCoException.JCO_ERROR_SYSTEM_FAILURE, "replayed failure of " + name);
                    }
                    ReplayJcoFunctions.fill(real.getExportParameterList(), rec.json().get("export"));
                    ReplayJcoFunctions.fill(real.getChangingParameterList(), rec.json().get("changing"));
                    ReplayJcoFunctions.fill(real.getTableParameterList(), rec.json().get("tables"));
                    afterFill.accept(real);
                    return null;
                });
    }

    private void compareImports(OdpCallRecords.Call rec, JCoFunction f) {
        JsonNode imp = rec.json().get("import");
        if (imp == null || imp.isNull()) {
            return;
        }
        JCoParameterList pl = f.getImportParameterList();
        for (int i = 0; i < imp.get("meta").size(); i++) {
            String n = imp.get("meta").get(i).get("name").asText();
            JsonNode exp = imp.get("values").get(i);
            if (!exp.isValueNode()) {
                continue; // import tables (IT_PROJECTION, IT_SELECT) are not set by the load
            }
            if (n.equals("I_EXTRACTION_MODE") && allowedModeOverride != null) {
                if (!allowedModeOverride.equals(pl.getString(n))) {
                    importMismatches.add(rec.function() + "." + n);
                }
                continue;
            }
            if (!Objects.equals(exp.isNull() ? null : exp.asText(), pl.getString(n))) {
                importMismatches.add(rec.function() + "." + n);
            }
        }
    }
}
