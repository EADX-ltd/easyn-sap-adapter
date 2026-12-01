package com.eadx.bol.odptokafka.common.kafka;

import static com.eadx.bol.odptokafka.common.kafka.RecordFlag.DELETED;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import java.nio.charset.StandardCharsets;
import java.util.EnumSet;
import java.util.List;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.slf4j.LoggerFactory;

/**
 * The table-topic header contract: header {@code FLAGS} holds a comma list of flag names ({@code DELETED} only),
 * header {@code load_id} holds the load id as decimal text; an unknown flag on a consumed record is dropped with a
 * WARN naming it.
 */
class TableTopicHeadersTest {

    /** UTF-8 of {@code DELETED}. */
    private static final byte[] DELETED_BYTES = {0x44, 0x45, 0x4C, 0x45, 0x54, 0x45, 0x44};
    /** UTF-8 of the decimal text {@code 4711}. */
    private static final byte[] LOAD_ID_4711_BYTES = {0x34, 0x37, 0x31, 0x31};

    private final Logger headersLogger = (Logger) LoggerFactory.getLogger(TableTopicHeaders.class);
    private final ListAppender<ILoggingEvent> logged = new ListAppender<>();

    @BeforeEach
    void attachAppender() {
        logged.start();
        headersLogger.addAppender(logged);
    }

    @AfterEach
    void detachAppender() {
        headersLogger.detachAppender(logged);
        logged.stop();
    }

    @Test
    @DisplayName("a deleted record with a load id gets FLAGS=DELETED then load_id as decimal text")
    void deletedRecordWithLoadIdGetsFlagsThenLoadId() {
        List<Header> headers = TableTopicHeaders.of(EnumSet.of(DELETED), 4711L);

        assertEquals(List.of("FLAGS", "load_id"), headers.stream().map(Header::key).toList());
        assertArrayEquals(DELETED_BYTES, headers.get(0).value(), "header FLAGS");
        assertArrayEquals(LOAD_ID_4711_BYTES, headers.get(1).value(), "header load_id");
    }

    @Test
    @DisplayName("no flags and no load id give no header")
    void noFlagsAndNoLoadIdGiveNoHeader() {
        assertTrue(TableTopicHeaders.of(EnumSet.noneOf(RecordFlag.class), null).isEmpty(), "empty flag set");
        assertTrue(TableTopicHeaders.of(null, null).isEmpty(), "null flag set");
    }

    @Test
    @DisplayName("an unknown flag is dropped with one WARN naming it and the known flags are returned")
    void unknownFlagIsDroppedWithOneWarn() {
        RecordHeaders headers = new RecordHeaders();
        headers.add("FLAGS", "DELETED,NOPE".getBytes(StandardCharsets.UTF_8));

        assertEquals(EnumSet.of(DELETED), TableTopicHeaders.readFlags(headers));
        List<ILoggingEvent> warnings = logged.list.stream()
                .filter(event -> event.getLevel() == Level.WARN)
                .toList();
        assertEquals(1, warnings.size(), "WARN events");
        assertTrue(warnings.get(0).getFormattedMessage().contains("NOPE"),
                "WARN names the unknown flag: " + warnings.get(0).getFormattedMessage());
    }

    @Test
    @DisplayName("absent FLAGS header reads as no flags")
    void absentFlagsHeaderReadsAsNoFlags() {
        assertEquals(EnumSet.noneOf(RecordFlag.class), TableTopicHeaders.readFlags(new RecordHeaders()));
    }

    @Test
    @DisplayName("a FLAGS header without a value reads as no flags")
    void flagsHeaderWithoutValueReadsAsNoFlags() {
        RecordHeaders headers = new RecordHeaders();
        headers.add("FLAGS", (byte[]) null);

        assertEquals(EnumSet.noneOf(RecordFlag.class), TableTopicHeaders.readFlags(headers));
    }

    @Test
    @DisplayName("load_id reads back as the number written and as null when absent")
    void loadIdReadsBackAndIsNullWhenAbsent() {
        assertEquals(4711L, TableTopicHeaders.readLoadId(new RecordHeaders(TableTopicHeaders.of(null, 4711L))));
        assertNull(TableTopicHeaders.readLoadId(new RecordHeaders()));
    }
}
