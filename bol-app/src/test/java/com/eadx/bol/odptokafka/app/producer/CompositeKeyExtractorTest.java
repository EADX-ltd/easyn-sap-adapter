package com.eadx.bol.odptokafka.app.producer;

import com.eadx.bol.odptokafka.app.testtables.TwoPartKeyExtractor;
import com.eadx.bol.odptokafka.app.testtables.TwoPartKeyRow;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;

/**
 * A key extractor of a test-only table with a two-part key (fields {@code first}, {@code second}), built on the
 * product's key helpers as a table's key extractor is, is the subject: a composite key must not collide when the
 * separator moves between parts. Expected values come from the key encoding rule (each part escapes {@code \} and
 * {@code .}, a null part is written empty, as an empty part, parts joined with {@code .}), never from the extractor's
 * own output.
 */
class CompositeKeyExtractorTest {

    private final TwoPartKeyExtractor extractor = new TwoPartKeyExtractor();

    private static TwoPartKeyRow record(String first, String second) {
        return new TwoPartKeyRow(first, second);
    }

    @Test
    @DisplayName("L1-01 key of a two-part key differs when the separator moves between parts")
    void separatorMovedBetweenPartsGivesDifferentKeys() {
        assertNotEquals(extractor.apply(record("A.B", "C")), extractor.apply(record("A", "B.C")),
                "two-part key first/second: separator moved between parts gives the same key");
    }

    @Test
    @DisplayName("L1-01 key writes a null key part as the empty initial value")
    void nullPartIsWrittenAsEmptyPart() {
        assertEquals(".X", extractor.apply(record(null, "X")),
                "two-part key first: null part not written as empty");
    }

    @Test
    @DisplayName("L1-01 key without separator or null is the plain dotted key")
    void plainPartsGiveThePlainDottedKey() {
        assertEquals("M1.B1", extractor.apply(record("M1", "B1")),
                "two-part key first/second: plain parts joined with the separator");
    }
}
