package com.eadx.bol.odptokafka.app.logging;

import static org.assertj.core.api.Assertions.assertThat;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.LoggerContext;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.classic.spi.LoggingEvent;
import ch.qos.logback.core.Appender;
import ch.qos.logback.core.ConsoleAppender;
import ch.qos.logback.core.FileAppender;
import ch.qos.logback.core.encoder.LayoutWrappingEncoder;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.TimeZone;
import java.util.regex.Pattern;
import org.assertj.core.api.SoftAssertions;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.logging.LogFile;
import org.springframework.boot.logging.LoggingInitializationContext;
import org.springframework.boot.logging.LoggingSystem;
import org.springframework.mock.env.MockEnvironment;

/**
 * The application's {@code logback-spring.xml}, initialised the way Spring Boot's logging listener does it: through
 * the Logback logging system with an environment whose active profiles are set per case. The levels and appenders are
 * read back from the Logback logger context, so no Spring context, broker or SAP system takes part.
 */
class LogbackConfigurationTest {

    private static final String CONFIG = "classpath:logback-spring.xml";

    private final LoggingSystem loggingSystem = LoggingSystem.get(getClass().getClassLoader());

    @TempDir
    Path logDir;

    @AfterEach
    void restoreDefaultProfile() {
        System.clearProperty("LOG_PATH");
        System.clearProperty("LOG_FILE");
        initialize(new MockEnvironment());
    }

    @Test
    @DisplayName("Kafka WARN lines reach the log")
    void kafkaWarnLinesAreEnabled() {
        LoggerContext context = initialize(new MockEnvironment());

        Logger networkClient = context.getLogger("org.apache.kafka.clients.NetworkClient");
        SoftAssertions softly = new SoftAssertions();
        softly.assertThat(networkClient.isWarnEnabled())
                .as("org.apache.kafka.clients.NetworkClient WARN enabled").isTrue();
        softly.assertThat(networkClient.isInfoEnabled())
                .as("org.apache.kafka.clients.NetworkClient INFO enabled (WARN, not wider)").isFalse();
        softly.assertThat(context.getLogger("io.confluent.kafka.serializers.KafkaAvroSerializer").isWarnEnabled())
                .as("io.confluent.kafka.serializers.KafkaAvroSerializer WARN enabled").isTrue();
        softly.assertAll();
    }

    @Test
    @DisplayName("the default profile logs to the console only")
    void defaultProfileLogsToConsoleOnly() {
        LoggerContext context = initialize(environment());

        assertThat(rootAppenders(context)).as("appenders on the root logger in the default profile")
                .hasSize(1)
                .allSatisfy(appender -> assertThat(appender).isInstanceOf(ConsoleAppender.class));
    }

    @Test
    @DisplayName("the file profile adds exactly one file appender")
    void fileProfileAddsExactlyOneFileAppender() {
        LoggerContext context = initialize(environment("file"));

        List<FileAppender<ILoggingEvent>> files = fileAppenders(rootAppenders(context));
        assertThat(files).as("file appenders on the root logger under profile file").hasSize(1);
        assertThat(Path.of(files.get(0).getFile())).as("file of the file appender under profile file")
                .isEqualTo(logDir.resolve("app.log"));
    }

    @ParameterizedTest(name = "profiles {0}")
    @ValueSource(strings = {"intg", "intg,file"})
    @DisplayName("no profile writes a line to two files")
    void noProfileWritesToTwoFiles(String profiles) {
        LoggerContext context = initialize(environment(profiles.split(",")));

        List<FileAppender<ILoggingEvent>> files = fileAppenders(rootAppenders(context));
        assertThat(files.size())
                .as("file appenders on the root logger under profiles %s: %s", profiles,
                        files.stream().map(Appender::getName).toList())
                .isLessThanOrEqualTo(1);
    }

    @Test
    @DisplayName("a line starts with an ISO-8601 time with milliseconds and zone and carries table and loadId")
    void lineCarriesIsoTimeAndLoadContext() {
        // UTC is the zone where a pattern letter printing "Z" instead of an offset would show
        TimeZone previous = TimeZone.getDefault();
        String line;
        try {
            TimeZone.setDefault(TimeZone.getTimeZone("UTC"));
            LoggerContext context = initialize(new MockEnvironment());
            ConsoleAppender<ILoggingEvent> console = (ConsoleAppender<ILoggingEvent>) rootAppenders(context).get(0);
            LoggingEvent event = new LoggingEvent(getClass().getName(),
                    context.getLogger("com.eadx.bol.odptokafka.SomeService"), Level.INFO, "loaded", null, null);
            event.setMDCPropertyMap(Map.of("table", "TABLE_A", "loadId", "4711"));
            line = ((LayoutWrappingEncoder<ILoggingEvent>) console.getEncoder()).getLayout().doLayout(event);
        } finally {
            TimeZone.setDefault(previous);
        }

        SoftAssertions softly = new SoftAssertions();
        softly.assertThat(Pattern.compile("^\\d{4}-\\d{2}-\\d{2}T\\d{2}:\\d{2}:\\d{2}\\.\\d{3}[+-]\\d{2}:?\\d{2}")
                        .matcher(line).find())
                .as("timestamp: ISO-8601 with milliseconds and zone offset at the start of the line").isTrue();
        softly.assertThat(line).as("table").contains("table=TABLE_A");
        softly.assertThat(line).as("loadId").contains("loadId=4711");
        softly.assertAll();
    }

    /** An environment with the given active profiles whose log path is the test's temporary directory. */
    private MockEnvironment environment(String... activeProfiles) {
        MockEnvironment environment = new MockEnvironment().withProperty("logging.file.path", logDir.toString());
        environment.setActiveProfiles(activeProfiles);
        return environment;
    }

    private static List<Appender<ILoggingEvent>> rootAppenders(LoggerContext context) {
        List<Appender<ILoggingEvent>> appenders = new ArrayList<>();
        Iterator<Appender<ILoggingEvent>> iterator =
                context.getLogger(org.slf4j.Logger.ROOT_LOGGER_NAME).iteratorForAppenders();
        iterator.forEachRemaining(appenders::add);
        return appenders;
    }

    private static List<FileAppender<ILoggingEvent>> fileAppenders(List<Appender<ILoggingEvent>> appenders) {
        List<FileAppender<ILoggingEvent>> files = new ArrayList<>();
        for (Appender<ILoggingEvent> appender : appenders) {
            if (appender instanceof FileAppender<ILoggingEvent> file) {
                files.add(file);
            }
        }
        return files;
    }

    /**
     * Initialises the logging system afresh on the application's configuration and returns its logger context; the log
     * file comes from the environment, as Spring Boot's logging listener passes it.
     */
    private LoggerContext initialize(MockEnvironment environment) {
        loggingSystem.cleanUp();
        loggingSystem.beforeInitialize();
        loggingSystem.initialize(new LoggingInitializationContext(environment), CONFIG,
                LogFile.get(environment));
        return (LoggerContext) LoggerFactory.getILoggerFactory();
    }
}
