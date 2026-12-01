package com.eadx.bol.odptokafka.app.settings;

import static org.assertj.core.api.Assertions.assertThat;

import com.eadx.bol.odptokafka.adapter.retry.SapBackoffPolicyImpl;
import com.eadx.bol.odptokafka.adapter.retry.SapRetryPolicyImpl;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

/**
 * A non-number for a numeric SAP retry setting stops the start-up of a context holding the SAP retry policies, and
 * the failure names the setting's key, so the operator sees which variable is wrong.
 */
class SapRetryMalformedValueTest {

    private static final String KEY = "sap.retry.max-attempts";

    @Test
    @DisplayName("a non-number SAP retry setting stops start-up naming its key")
    void malformedValueStopsStartUpNamingItsKey() {
        SettingsRunner.withFiles()
                .withUserConfiguration(SapRetryPolicyImpl.class, SapBackoffPolicyImpl.class)
                .withPropertyValues(KEY + "=abc")
                .run(context -> {
                    Throwable failure = context.getStartupFailure();
                    assertThat(failure).as("start-up failure").isNotNull();
                    List<String> messages = new ArrayList<>();
                    for (Throwable cause = failure; cause != null; cause = cause.getCause()) {
                        messages.add(String.valueOf(cause.getMessage()));
                    }
                    assertThat(messages).as("messages of the start-up failure's cause chain name the key")
                            .anyMatch(message -> message.contains(KEY));
                });
    }
}
