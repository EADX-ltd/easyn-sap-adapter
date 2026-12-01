package com.eadx.bol.odptokafka.common.configuration;

import com.eadx.bol.odptokafka.common.json.BooleanJsonDeserializer;
import com.eadx.bol.odptokafka.common.json.CustomInstantDeserializer;
import com.eadx.bol.odptokafka.common.json.CustomLocalDateDeserializer;
import com.eadx.bol.odptokafka.common.json.CustomLocalDateTimeDeserializer;
import com.eadx.bol.odptokafka.common.json.CustomLocalTimeDeserializer;
import com.eadx.bol.odptokafka.common.json.IntegerJsonDeserializer;
import com.eadx.bol.odptokafka.common.json.ShortJsonDeserializer;
import com.eadx.bol.odptokafka.common.util.IdGenerator;
import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.databind.module.SimpleModule;
import com.fasterxml.jackson.dataformat.csv.CsvMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import com.fasterxml.jackson.module.afterburner.AfterburnerModule;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.jackson.Jackson2ObjectMapperBuilderCustomizer;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Primary;
import org.springframework.core.Ordered;
import org.springframework.http.converter.json.Jackson2ObjectMapperBuilder;

import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;

import static com.eadx.bol.odptokafka.common.util.BeanNames.DEFAULT_MAPPER;
import static com.eadx.bol.odptokafka.common.util.BeanNames.REST_MAPPER;
import static com.eadx.bol.odptokafka.common.util.BeanNames.SAP_MAPPER;

/**
 * The shared components of every bol application, imported by the library's auto-configuration: the id generator and
 * the JSON and CSV mappers, registered under the bean names of {@code BeanNames}. The REST mapper is primary; the
 * other mappers are injected by name.
 */
@Configuration
public class CommonComponentsConfig {

    /**
     * The one id generator of this context, unless the context declares its own.
     *
     * @return a generator with a node id derived from this host
     */
    @Bean
    @ConditionalOnMissingBean
    public IdGenerator idGenerator() {
        return new IdGenerator();
    }

    /**
     * The mapper of the REST answers, built by Spring Boot's auto-configured builder: {@code spring.jackson.*}
     * properties, Boot's defaults (dates and times as ISO-8601 strings) and every builder customizer apply, among
     * them {@link RestMapperDefaults}. Primary, so the HTTP message converters take it.
     *
     * @param builder Spring Boot's auto-configured builder
     * @return the REST mapper
     */
    @Bean(name = REST_MAPPER)
    @Primary
    public ObjectMapper restObjectMapper(Jackson2ObjectMapperBuilder builder) {
        return builder.build();
    }

    /**
     * bol's defaults for the REST mapper, applied before Spring Boot's own customizer so that every
     * {@code spring.jackson.*} property overrides them.
     *
     * @return the customizer
     */
    @Bean
    public RestMapperDefaults restMapperDefaults() {
        return new RestMapperDefaults();
    }

    /**
     * The general-purpose mapper, a fresh {@link ObjectMapper} not touched by {@code spring.jackson.*} properties:
     * null fields are left out on write; unknown properties and empty beans are tolerated; an unknown enum value
     * reads as {@code null}; Java time types and the lenient SAP number, date and time deserializers are registered.
     * {@link Instant} uses Jackson's own deserializer here, unlike {@link #sapObjectMapper()}.
     *
     * @return the mapper registered under {@code BeanNames.DEFAULT_MAPPER}
     */
    @Bean(name = DEFAULT_MAPPER)
    public ObjectMapper objectMapper() {
        ObjectMapper mapper = new ObjectMapper();
        mapper.configure(SerializationFeature.FAIL_ON_EMPTY_BEANS, false);
        mapper.configure(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES, false);
        mapper.configure(DeserializationFeature.READ_UNKNOWN_ENUM_VALUES_AS_NULL, true);

        mapper.setSerializationInclusion(JsonInclude.Include.NON_NULL);
        mapper.registerModule(new AfterburnerModule());
        mapper.registerModule(new JavaTimeModule());
        registerCustomDeserializers(mapper);

        return mapper;
    }

    /**
     * The mapper for SAP data: like {@link #objectMapper()}, except that null fields are written (every column is
     * kept), SAP flags read as booleans ({@code X} or {@code true} in any case true, {@code false} in any case false,
     * blank {@code null}, or {@code false} into a primitive {@code boolean}, any other text fails the read) and
     * {@link Instant} goes through bol's SAP timestamp deserializer.
     *
     * @return the mapper registered under {@code BeanNames.SAP_MAPPER}
     */
    @Bean(name = SAP_MAPPER)
    public ObjectMapper sapObjectMapper() {
        ObjectMapper mapper = new ObjectMapper();

        mapper.configure(SerializationFeature.FAIL_ON_EMPTY_BEANS, false);
        mapper.configure(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES, false);
        mapper.configure(DeserializationFeature.READ_UNKNOWN_ENUM_VALUES_AS_NULL, true);

        mapper.setSerializationInclusion(JsonInclude.Include.ALWAYS);
        mapper.registerModule(new AfterburnerModule());
        mapper.registerModule(new JavaTimeModule());
        registerCustomDeserializersSap(mapper);
        return mapper;
    }

    /**
     * The mapper for CSV uploads of SAP rows. Strict about columns: a column that matches no property fails the
     * read, where the JSON mappers ignore it. Null fields are left out on write; an unknown enum value reads as
     * {@code null}; SAP flags and the lenient SAP number, date and time values read as on the ODP path. Jackson's
     * Java time module is not registered, so of the {@code java.time} types only {@link LocalDate},
     * {@link LocalDateTime} and {@link LocalTime} can be read.
     *
     * @return the CSV mapper, bean name {@code sapCsvMapper}
     */
    @Bean
    public CsvMapper sapCsvMapper() {
        CsvMapper mapper = new CsvMapper();

        mapper.configure(SerializationFeature.FAIL_ON_EMPTY_BEANS, false);
        mapper.configure(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES, true);
        mapper.configure(DeserializationFeature.READ_UNKNOWN_ENUM_VALUES_AS_NULL, true);

        mapper.setSerializationInclusion(JsonInclude.Include.NON_NULL);
        mapper.registerModule(new AfterburnerModule());

        registerCustomDeserializers(mapper);
        registerSapFlagDeserializer(mapper);

        return mapper;
    }

    /**
     * CSV rows carry SAP flags as ODP does: the same rule on both paths ({@code X} or {@code true} in any case true,
     * {@code false} in any case false, blank {@code null} or {@code false} into a primitive, any other text fails).
     */
    private static void registerSapFlagDeserializer(ObjectMapper mapper) {
        SimpleModule flagModule = new SimpleModule("sap-flags");
        flagModule.addDeserializer(Boolean.class, new BooleanJsonDeserializer());
        flagModule.addDeserializer(boolean.class, BooleanJsonDeserializer.forPrimitive());
        mapper.registerModule(flagModule);
    }

    /**
     * The REST wire format bol had before the mapper came from Spring Boot's builder, dates aside: no null fields,
     * empty beans and unknown properties tolerated, unknown enum values read as null, the Afterburner module and
     * the lenient SAP date, time and number deserializers. Ordered ahead of Boot's standard customizer (order 0),
     * so {@code spring.jackson.*} properties win; the modules go in through a post-configurer, which keeps the
     * modules Boot registers.
     */
    public static class RestMapperDefaults implements Jackson2ObjectMapperBuilderCustomizer, Ordered {

        /** The order of this customizer: ahead of Spring Boot's standard customizer. */
        public static final int ORDER = -1;

        @Override
        public void customize(Jackson2ObjectMapperBuilder builder) {
            builder.serializationInclusion(JsonInclude.Include.NON_NULL)
                    .featuresToDisable(SerializationFeature.FAIL_ON_EMPTY_BEANS,
                            DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES)
                    .featuresToEnable(DeserializationFeature.READ_UNKNOWN_ENUM_VALUES_AS_NULL)
                    .postConfigurer(mapper -> {
                        mapper.registerModule(new AfterburnerModule());
                        registerCustomDeserializers(mapper);
                    });
        }

        @Override
        public int getOrder() {
            return ORDER;
        }
    }

    private static void registerCustomDeserializers(ObjectMapper mapper) {
        SimpleModule simpleModule = new SimpleModule();
        addNumberAndDateDeserializers(simpleModule);
        mapper.registerModule(simpleModule);
    }

    private static void registerCustomDeserializersSap(ObjectMapper mapper) {
        SimpleModule simpleModule = new SimpleModule();
        simpleModule.addDeserializer(Boolean.class, new BooleanJsonDeserializer());
        simpleModule.addDeserializer(boolean.class, BooleanJsonDeserializer.forPrimitive());
        addNumberAndDateDeserializers(simpleModule);
        simpleModule.addDeserializer(Instant.class, new CustomInstantDeserializer());
        mapper.registerModule(simpleModule);
    }

    /** The lenient SAP number, date and time deserializers every mapper of this class registers. */
    private static void addNumberAndDateDeserializers(SimpleModule simpleModule) {
        simpleModule.addDeserializer(Short.class, new ShortJsonDeserializer());
        simpleModule.addDeserializer(Integer.class, new IntegerJsonDeserializer());
        simpleModule.addDeserializer(LocalDateTime.class, new CustomLocalDateTimeDeserializer());
        simpleModule.addDeserializer(LocalDate.class, new CustomLocalDateDeserializer());
        simpleModule.addDeserializer(LocalTime.class, new CustomLocalTimeDeserializer());
    }

}
