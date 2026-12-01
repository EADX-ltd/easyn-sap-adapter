package com.eadx.bol.odptokafka.adapter.dto.odp.sap;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Pins {@link ViewCreationStatus#fromMessage}: each of the three messages of the view creation maps to its status,
 * any other message to null.
 */
class ViewCreationStatusTest {

    @ParameterizedTest(name = "\"{0}\" maps to {1}")
    @CsvSource({
            "View Created Successfully, CREATED",
            "View Updated Successfully, UPDATED",
            "No Change in Source Object, NOT_MODIFIED"
    })
    void knownMessageMapsToItsStatus(String message, ViewCreationStatus expected) {
        assertThat(ViewCreationStatus.fromMessage(message)).isEqualTo(expected);
    }

    @Test
    @DisplayName("an unknown message maps to null")
    void unknownMessageMapsToNull() {
        assertThat(ViewCreationStatus.fromMessage("View Creation Failed")).isNull();
    }
}
