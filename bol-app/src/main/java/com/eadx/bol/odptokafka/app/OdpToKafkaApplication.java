package com.eadx.bol.odptokafka.app;

import com.eadx.bol.odptokafka.common.configuration.BasicAuthRestConfig;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.annotation.Import;
import org.springframework.kafka.annotation.EnableKafka;

/**
 * The Spring Boot application of bol, with basic-auth REST security and Kafka listeners enabled.
 * Which role an instance plays is set by the {@code *.enabled} properties its beans are conditional on.
 */
@SpringBootApplication
@Import(BasicAuthRestConfig.class)
@EnableKafka
// Spring instantiates the application class as a configuration bean, so it cannot have a private constructor
@SuppressWarnings({"PMD.UseUtilityClass", "checkstyle:HideUtilityClassConstructor"})
public class OdpToKafkaApplication {

    /**
     * Starts the Spring application context of this class; a failure to start is thrown by Spring Boot.
     *
     * @param args the command-line arguments, passed to Spring Boot (for example {@code --key=value} property overrides)
     */
    public static void main(String[] args) {
        SpringApplication.run(OdpToKafkaApplication.class, args);
    }

}
