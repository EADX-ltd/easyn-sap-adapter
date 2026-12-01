package com.eadx.bol.odptokafka.adapter.probe;

import org.springframework.stereotype.Component;

/**
 * Probe for {@code AdapterPackageScanTest}: a {@code @Component} in the adapter package of a test source
 * set, on the application's classpath. It exists to show that the library auto-configuration imports its beans by
 * name and scans no package: a component scan of {@code com.eadx.bol.odptokafka.adapter} would make it a bean.
 */
@Component
public class StrayAdapterComponent {
}
