package com.eadx.bol.odptokafka.app.replay;

import com.fasterxml.jackson.databind.JsonNode;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.DynamicTest;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Layer 3 SAP-side Replay on the sample recording: the delta load of the sample table, replayed from its recorded ODP
 * calls and checked against the test's own reading of them; the empty table is the sample's calls with every FETCH page
 * emptied. {@link #servedTables} replays every served table of a recording root that holds summaries.
 */
@ExtendWith(NativeJcoLibrary.class)
class OdpReplayTest {

    @Test
    @DisplayName("L3-01 L3-02 L3-03 L3-06 delta load of the sample table equals the recorded pages")
    void sampleTable() throws Exception {
        assertTrue(Files.isDirectory(SampleRecording.dir()), "no sample recording " + SampleRecording.TABLE);
        OdpReplayVerifier.verifyDelta(SampleRecording.dir(), null);
    }

    @Test
    @DisplayName("L3-09 empty sample table gives no record and no error")
    void emptySampleTable() throws Exception {
        List<OdpCallRecords.Call> empty = EtReturnRows.withEmptyFetch(SampleRecording.calls());
        assertTrue(OdpCallRecords.rows(empty).isEmpty(), "table " + SampleRecording.TABLE + ": a FETCH page holds rows");
        OdpReplayVerifier.verifyDelta(SampleRecording.TABLE, empty);
    }

    /** One dynamic test per {@code ok} or {@code empty} table of the index under {@code odpRoot}. */
    static Stream<DynamicTest> servedTables(Path odpRoot) throws IOException {
        Map<String, JsonNode> index = OdpCallRecords.index(odpRoot);
        long failed = index.values().stream().filter(s -> "failed".equals(s.get("status").asText())).count();
        Map<String, JsonNode> served = new java.util.TreeMap<>();
        index.forEach((t, s) -> {
            String status = s.get("status").asText();
            if (status.equals("ok") || status.equals("empty")) {
                served.put(t, s);
            }
        });
        assertEquals(index.size() - failed, served.size(), "served tables vs index minus failed tables");
        assertFalse(served.isEmpty(), "no served table under " + odpRoot);
        return served.entrySet().stream().map(e -> {
            String t = e.getKey();
            String name = "empty".equals(e.getValue().get("status").asText())
                    ? "L3-09 " + t + " empty table gives no record and no error"
                    : "L3-01 L3-02 L3-03 L3-06 " + t + " delta load equals the recorded pages";
            return DynamicTest.dynamicTest(name, () -> OdpReplayVerifier.verifyDelta(odpRoot.resolve(t), e.getValue()));
        });
    }
}
