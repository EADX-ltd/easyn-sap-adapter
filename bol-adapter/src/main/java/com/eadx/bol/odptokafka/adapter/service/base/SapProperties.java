package com.eadx.bol.odptokafka.adapter.service.base;

import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * The SAP extraction setting under the prefix {@code sap}: the maximum ODP package size. The value stays a
 * {@code String}; {@link AbstractOdpService#setPackageSizeBytes(String)} parses it and names the key when it is not
 * an integer.
 *
 * @param packageSizeBytes the maximum ODP package size in bytes as configured, from {@code sap.package-size-bytes}
 */
@ConfigurationProperties("sap")
public record SapProperties(String packageSizeBytes) {
}
