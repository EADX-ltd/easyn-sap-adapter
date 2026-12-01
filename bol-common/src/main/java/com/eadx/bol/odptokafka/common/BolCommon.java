package com.eadx.bol.odptokafka.common;

import com.eadx.bol.odptokafka.common.configuration.BolRetryConfiguration;
import com.eadx.bol.odptokafka.common.configuration.CommonComponentsConfig;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.jackson.JacksonAutoConfiguration;
import org.springframework.context.annotation.Import;

/**
 * Auto-configuration of bol-common, the only entry of its {@code AutoConfiguration.imports} file. It scans nothing and
 * imports the shared components and the retry configuration by name, as Spring Boot asks of an auto-configuration.
 * It runs before Spring Boot's Jackson auto-configuration, so that its mappers are defined when Jackson's own
 * {@code ObjectMapper} checks for a missing bean and backs off.
 */
@AutoConfiguration(before = JacksonAutoConfiguration.class)
@Import({CommonComponentsConfig.class, BolRetryConfiguration.class})
class BolCommon {

}
