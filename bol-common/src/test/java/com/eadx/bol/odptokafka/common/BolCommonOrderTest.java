package com.eadx.bol.odptokafka.common;

import static org.assertj.core.api.Assertions.assertThat;

import com.eadx.bol.odptokafka.common.util.BeanNames;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.time.LocalDate;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.autoconfigure.jackson.JacksonAutoConfiguration;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;

/**
 * Tests that bol-common's auto-configuration declares that it runs before Spring Boot's Jackson auto-configuration, and
 * that with both present the primary {@code ObjectMapper} is bol-common's REST mapper and Jackson's own mapper backs
 * off. An {@code ApplicationContextRunner} over both auto-configurations.
 */
@DisplayName("BolCommon runs before Jackson's auto-configuration")
class BolCommonOrderTest {

    private final ApplicationContextRunner runner = new ApplicationContextRunner()
            .withConfiguration(AutoConfigurations.of(JacksonAutoConfiguration.class, BolCommon.class));

    @Test
    @DisplayName("BolCommon's @AutoConfiguration names JacksonAutoConfiguration in before")
    void declaresJacksonInBefore() {
        assertThat(BolCommon.class.getAnnotation(AutoConfiguration.class).before())
                .containsExactly(JacksonAutoConfiguration.class);
    }

    @Test
    @DisplayName("with Jackson's auto-configuration present, the primary ObjectMapper is BolCommon's REST mapper")
    void primaryMapperIsTheRestMapper() {
        runner.run(context -> {
            assertThat(context).hasNotFailed();
            assertThat(context).doesNotHaveBean("jacksonObjectMapper");
            assertThat(context).getBean(ObjectMapper.class).isSameAs(context.getBean(BeanNames.REST_MAPPER));
            assertThat(context.getBean(ObjectMapper.class).writeValueAsString(LocalDate.of(2024, 1, 31)))
                    .isEqualTo("\"2024-01-31\"");
        });
    }
}
