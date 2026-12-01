package com.eadx.bol.odptokafka.app.replay;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The replay verifier's key rule reads composite keys in the escaped form: a key part holding the separator or the
 * escape carries it escaped ({@code \.}, {@code \\}); a null key part is written empty, as an empty part.
 */
class OdpReplayVerifierKeyTest {

    private static final String CLIENT = OdpReplayRig.CLIENT;

    @Test
    @DisplayName("L1-01 replay key rule reads an escaped separator inside a key part")
    void escapedSeparatorInsideKeyPart() {
        Map<String, String> row = Map.of("MATNR", "A.B", "CHARG", "C");

        assertTrue(OdpReplayVerifier.keyMatches(CLIENT + ".A\\.B.C", row), "key with escaped MATNR");
        assertTrue(OdpReplayVerifier.keyMatches(CLIENT + ".A.B.C", row), "key with unescaped MATNR");
    }

    @Test
    @DisplayName("L1-01 replay key rule reads an empty key part as an initial value and knows no null marker")
    void emptyKeyPartIsInitialAndNoNullMarker() {
        assertTrue(OdpReplayVerifier.keyMatches(CLIENT + "..X", Map.of("MATNR", "", "CHARG", "X")),
                "key with empty MATNR");
        assertFalse(OdpReplayVerifier.keyMatches(CLIENT + ".\\N.X", Map.of("CHARG", "X")),
                "key with a null marker for MATNR");
    }
}
