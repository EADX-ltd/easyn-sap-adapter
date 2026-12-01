package com.eadx.bol.odptokafka.app.operation;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * The one-line summary of a table's outcome that the bulk operations join into their failure
 * summary: a failed table reads {@code <table> (<reason>)}, a handled one its name alone.
 */
class TableOutcomeTest {

    @Test
    @DisplayName("summaryLine of a failed outcome reads <table> (<reason>), of a done outcome the table alone")
    void summaryLineNamesTheTableAndTheReasonOfAFailure() {
        assertEquals("T023T (stated reason)", TableOutcome.failed("T023T", "stated reason").summaryLine(),
                "summary line of a failed outcome");
        assertEquals("T023T", TableOutcome.done("T023T").summaryLine(), "summary line of a done outcome");
    }
}
