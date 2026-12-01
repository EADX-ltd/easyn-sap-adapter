package com.eadx.bol.odptokafka.adapter.odp.impl;

import jakarta.validation.Valid;
import jakarta.validation.constraints.Positive;
import java.time.Duration;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;
import org.springframework.boot.context.properties.bind.Name;
import org.springframework.validation.annotation.Validated;

/**
 * The ODP settings under the prefix {@code odp}: how long a caller waits for the SAP connection, how long a load
 * waits for its table lock, and whether the ODP services run.
 *
 * @param connection the connection settings, under {@code odp.connection}
 * @param load       the load settings, under {@code odp.load}
 * @param services   the services flag, under {@code odp.services}
 */
@Validated
@ConfigurationProperties("odp")
public record OdpProperties(@Valid @DefaultValue Connection connection, @DefaultValue Load load,
                            @DefaultValue Services services) {

    /**
     * The connection settings, under the prefix {@code odp.connection}. The component is bound by the name
     * {@code wait}, which a record cannot use as a component name.
     *
     * @param openWait the wait for the connection to open, under {@code odp.connection.wait}
     */
    public record Connection(@Valid @Name("wait") @DefaultValue Wait openWait) {
    }

    /**
     * The wait for the SAP connection to open, under the prefix {@code odp.connection.wait}.
     *
     * @param ms how long a caller waits for the connection to open, in milliseconds, from
     *           {@code odp.connection.wait.ms}; absent or not greater than 0 stops start-up with a binding error
     *           naming the key
     */
    public record Wait(@Positive(message = "odp.connection.wait.ms must be greater than 0") long ms) {
    }

    /**
     * The load settings, under the prefix {@code odp.load}.
     *
     * @param lockWait how long a load waits for the table lock held by another load
     */
    public record Load(Duration lockWait) {
    }

    /**
     * The services flag, under the prefix {@code odp.services}.
     *
     * @param enabled whether the ODP services run, as configured
     */
    public record Services(String enabled) {
    }
}
