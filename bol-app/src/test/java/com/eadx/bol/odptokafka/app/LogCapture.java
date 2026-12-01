package com.eadx.bol.odptokafka.app;

import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import org.slf4j.LoggerFactory;

import java.util.List;

/**
 * The one log capture of the bol-app tests: attaches a started Logback {@link ListAppender} to the logger of a class
 * and detaches and stops it on {@link #close()}, so a test reads the lines that class logged inside a
 * try-with-resources block. The captured lines stay readable after the close.
 */
public final class LogCapture implements AutoCloseable {

    private final Logger logger;
    private final ListAppender<ILoggingEvent> appender;

    private LogCapture(Logger logger, ListAppender<ILoggingEvent> appender) {
        this.logger = logger;
        this.appender = appender;
    }

    /** Starts capturing what the logger of {@code source} logs from now until {@link #close()}. */
    public static LogCapture attach(Class<?> source) {
        Logger logger = (Logger) LoggerFactory.getLogger(source);
        ListAppender<ILoggingEvent> appender = new ListAppender<>();
        appender.start();
        logger.addAppender(appender);
        return new LogCapture(logger, appender);
    }

    /** Returns the formatted messages captured so far, in the order they were logged. */
    public List<String> messages() {
        synchronized (appender) {
            return appender.list.stream()
                    .map(ILoggingEvent::getFormattedMessage)
                    .toList();
        }
    }

    /** Detaches the appender from the logger and stops it; the captured messages stay readable. */
    @Override
    public void close() {
        logger.detachAppender(appender);
        appender.stop();
    }
}
