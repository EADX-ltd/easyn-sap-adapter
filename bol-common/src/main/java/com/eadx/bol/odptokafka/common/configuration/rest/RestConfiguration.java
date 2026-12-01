package com.eadx.bol.odptokafka.common.configuration.rest;

import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.http.converter.HttpMessageConverter;
import org.springframework.http.converter.xml.Jaxb2RootElementHttpMessageConverter;
import org.springframework.web.client.RestTemplate;

/**
 * The HTTP client and the XML message converter of a REST-serving application, imported through
 * {@code BasicAuthRestConfig}.
 */
@Configuration
public class RestConfiguration {

    /**
     * A plain {@link RestTemplate}: Spring's default converters, no timeouts, no authentication and no error handler
     * beyond the default one, which throws on a 4xx or 5xx answer.
     *
     * @return a new template, bean name {@code restTemplate}
     */
    @Bean
    public RestTemplate restTemplate() {
        return new RestTemplate();
    }

    /**
     * A converter that reads and writes JAXB-annotated classes ({@code @XmlRootElement} or {@code @XmlType}) as XML.
     * Spring Boot adds every {@link HttpMessageConverter} bean to the converters of Spring MVC, so REST endpoints can
     * answer such classes as XML.
     *
     * @return the JAXB converter
     */
    @Bean
    public HttpMessageConverter<Object> oxmHttpMessageConverter() {
        return new Jaxb2RootElementHttpMessageConverter();
    }

}
