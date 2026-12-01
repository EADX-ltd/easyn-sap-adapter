package com.eadx.bol.odptokafka.adapter.service.base;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Pins {@link PendingErrors}: {@code add} keeps the newest {@code max} errors oldest first and counts the older ones
 * it drops, {@code isEmpty} holds only with nothing kept and nothing dropped, and {@code render} joins the kept errors
 * with newlines behind a line naming the dropped count.
 */
class PendingErrorsTest {

    @Test
    @DisplayName("add keeps the newest max errors and counts the dropped ones")
    void addKeepsTheNewestMaxErrorsAndCountsTheDroppedOnes() {
        PendingErrors pending = PendingErrors.NONE
                .add("e1", 2)
                .add("e2", 2)
                .add("e3", 2)
                .add("e4", 2);

        assertThat(pending.errors()).as("kept errors, oldest first").containsExactly("e3", "e4");
        assertThat(pending.dropped()).as("dropped count").isEqualTo(2);
    }

    @Test
    @DisplayName("add under the limit keeps every error and drops none")
    void addUnderTheLimitKeepsEveryError() {
        PendingErrors pending = PendingErrors.NONE.add("e1", 3).add("e2", 3);

        assertThat(pending.errors()).as("kept errors, oldest first").containsExactly("e1", "e2");
        assertThat(pending.dropped()).as("dropped count").isZero();
        assertThat(PendingErrors.NONE.errors()).as("NONE after add").isEmpty();
    }

    @Test
    @DisplayName("isEmpty only with no error and nothing dropped")
    void isEmptyOnlyWithNoErrorAndNothingDropped() {
        assertThat(PendingErrors.NONE.isEmpty()).as("NONE").isTrue();
        assertThat(new PendingErrors(List.of("e1"), 0).isEmpty()).as("one kept error").isFalse();
        assertThat(new PendingErrors(List.of(), 1).isEmpty()).as("nothing kept, one dropped").isFalse();
    }

    @Test
    @DisplayName("render joins with newlines")
    void renderJoinsWithNewlines() {
        PendingErrors pending = new PendingErrors(List.of("e1", "e2", "e3"), 0);

        assertThat(pending.render()).isEqualTo("e1\ne2\ne3");
    }

    @Test
    @DisplayName("render leads with the dropped count")
    void renderLeadsWithTheDroppedCount() {
        PendingErrors pending = new PendingErrors(List.of("e4", "e5"), 3);

        assertThat(pending.render()).isEqualTo("(3 earlier errors dropped)\ne4\ne5");
    }
}
