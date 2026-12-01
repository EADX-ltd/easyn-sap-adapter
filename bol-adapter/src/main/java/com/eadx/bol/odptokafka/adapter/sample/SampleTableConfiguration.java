package com.eadx.bol.odptokafka.adapter.sample;

import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.ComponentScan;
import org.springframework.context.annotation.Configuration;

/**
 * The switch of the sample table: with {@code bol.sample.enabled=true} it scans this package and so registers the
 * sample's key extractor, mapper, producer and service; unset or any other value leaves the sample out of the
 * context and of the table catalog. {@code BolGenerated} imports it, so nothing else reaches this package.
 */
@Configuration(proxyBeanMethods = false)
@ConditionalOnProperty(name = "bol.sample.enabled", havingValue = "true")
@ComponentScan
public class SampleTableConfiguration {
}
