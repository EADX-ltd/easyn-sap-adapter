package com.eadx.bol.odptokafka.adapter;

import io.micrometer.core.instrument.Metrics;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.extension.AfterEachCallback;
import org.junit.jupiter.api.extension.BeforeEachCallback;
import org.junit.jupiter.api.extension.ExtensionContext;

/**
 * The one test fixture that joins a registry to Micrometer's global registry, for the tests of every module
 * (shipped in the bol-adapter test-jar). Register it as an instance field with
 * {@code @RegisterExtension final GlobalMeterRegistry meters = new GlobalMeterRegistry();}: before each test a
 * fresh {@link SimpleMeterRegistry} joins {@link Metrics#globalRegistry}, after it the registry leaves and is
 * closed. Counters and timers read from {@link #registry()} therefore start at zero in every test; the gauges of
 * {@code LoadMeters.global()} keep their values across tests.
 */
public final class GlobalMeterRegistry implements BeforeEachCallback, AfterEachCallback {

    private SimpleMeterRegistry registry;

    /** Creates a fresh registry and adds it to Micrometer's global registry. */
    @Override
    public void beforeEach(ExtensionContext context) {
        registry = new SimpleMeterRegistry();
        Metrics.globalRegistry.add(registry);
    }

    /** Removes the test's registry from Micrometer's global registry and closes it. */
    @Override
    public void afterEach(ExtensionContext context) {
        Metrics.globalRegistry.remove(registry);
        registry.close();
    }

    /** The registry of the running test, joined to Micrometer's global registry. */
    public SimpleMeterRegistry registry() {
        return registry;
    }
}
