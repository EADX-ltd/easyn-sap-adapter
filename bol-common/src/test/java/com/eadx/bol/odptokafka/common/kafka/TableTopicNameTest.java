package com.eadx.bol.odptokafka.common.kafka;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

/**
 * Tests the table-topic naming rule {@code CPT_<AvroRecord>[_<VERSION>]} through {@link TableTopicName#of}, with the
 * expected names written out by hand from the rule.
 */
@DisplayName("TableTopicName builds CPT_<AvroRecord>[_<VERSION>]")
class TableTopicNameTest {

    @Test
    @DisplayName("a lower-case version is appended upper-cased after an underscore")
    void lowerCaseVersionIsUpperCased() {
        assertThat(TableTopicName.of("ACDOCA", "v2")).isEqualTo("CPT_ACDOCA_V2");
    }

    @Test
    @DisplayName("an upper-case version is appended as it is after an underscore")
    void upperCaseVersionIsAppended() {
        assertThat(TableTopicName.of("ACDOCA", "V2")).isEqualTo("CPT_ACDOCA_V2");
    }

    @Test
    @DisplayName("a null version gives the prefix and the record name only")
    void nullVersionIsNoVersion() {
        assertThat(TableTopicName.of("MARA", null)).isEqualTo("CPT_MARA");
    }

    @Test
    @DisplayName("an empty version gives the prefix and the record name only")
    void emptyVersionIsNoVersion() {
        assertThat(TableTopicName.of("MARA", "")).isEqualTo("CPT_MARA");
    }

    @Test
    @DisplayName("a blank version gives the prefix and the record name only")
    void blankVersionIsNoVersion() {
        assertThat(TableTopicName.of("MARA", " ")).isEqualTo("CPT_MARA");
    }

    @Test
    @DisplayName("the prefix of every table topic is CPT_")
    void prefixIsCpt() {
        assertThat(TableTopicName.PREFIX).isEqualTo("CPT_");
    }
}
