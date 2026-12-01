package com.eadx.bol.odptokafka.adapter.service.base;

import com.eadx.bol.odptokafka.adapter.odp.OdpDataProvider;
import com.eadx.bol.odptokafka.app.replay.NativeJcoLibrary;
import com.eadx.bol.odptokafka.app.replay.OdpReplayRig;
import com.eadx.bol.odptokafka.app.replay.SampleRecording;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.extension.ExtendWith;

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;

/**
 * The pending errors of a table service: written by failed loads, read once by the monitoring row. The service is the
 * real service of the sample table ({@link OdpReplayRig}, {@link SampleRecording}); SAP is a Mockito double that no
 * test reaches.
 */
@ExtendWith(NativeJcoLibrary.class)
class AbstractOdpServiceErrorTest {

    private static final String TABLE = SampleRecording.TABLE;

    private static AbstractOdpService<?, ?, ?> newService() throws Exception {
        return OdpReplayRig.of(TABLE, mock(OdpDataProvider.class), "1000").service();
    }

    @Test
    @DisplayName("two failures before one read both reach the reader")
    void twoFailuresBeforeOneRead() throws Exception {
        AbstractOdpService<?, ?, ?> service = newService();

        service.setError("<e1>");
        service.setError("<e2>");
        String read = service.getError().orElseThrow();

        assertNotNull(read);
        assertTrue(read.contains("<e1>"), "read lacks <e1>: " + read);
        assertTrue(read.contains("<e2>"), "read lacks <e2>: " + read);
    }

    @Test
    @DisplayName("an error is read once and the next read is empty")
    void errorIsReadOnce() throws Exception {
        AbstractOdpService<?, ?, ?> service = newService();

        service.setError("<e1>");
        String first = service.getError().orElseThrow();

        assertNotNull(first);
        assertTrue(first.contains("<e1>"), "read lacks <e1>: " + first);
        assertEquals(Optional.empty(), service.getError());
    }

    @Test
    @DisplayName("blank or null errors are ignored")
    void blankOrNullErrorsAreIgnored() throws Exception {
        AbstractOdpService<?, ?, ?> service = newService();

        service.setError(null);
        service.setError("  ");

        assertEquals(Optional.empty(), service.getError());
    }

    @Test
    @Timeout(value = 10, unit = TimeUnit.SECONDS)
    @DisplayName("concurrent writers and readers read each error exactly once")
    void concurrentWritersAndReaders() throws Exception {
        AbstractOdpService<?, ?, ?> service = newService();
        int writers = 4;
        int errorsPerWriter = 4;
        int readers = 2;
        CountDownLatch start = new CountDownLatch(1);
        AtomicBoolean writersDone = new AtomicBoolean(false);
        ConcurrentLinkedQueue<String> collected = new ConcurrentLinkedQueue<>();
        ExecutorService pool = Executors.newFixedThreadPool(writers + readers);
        try {
            List<Future<?>> writerFutures = new ArrayList<>();
            for (int t = 1; t <= writers; t++) {
                int writer = t;
                writerFutures.add(pool.submit(() -> {
                    start.await();
                    for (int i = 1; i <= errorsPerWriter; i++) {
                        service.setError("<w" + writer + "e" + i + ">");
                    }
                    return null;
                }));
            }
            List<Future<?>> readerFutures = new ArrayList<>();
            for (int r = 0; r < readers; r++) {
                readerFutures.add(pool.submit(() -> {
                    start.await();
                    while (!writersDone.get()) {
                        String read = service.getError().orElse(null);
                        if (read != null) {
                            collected.add(read);
                        }
                    }
                    return null;
                }));
            }

            start.countDown();
            for (Future<?> f : writerFutures) {
                f.get();
            }
            writersDone.set(true);
            for (Future<?> f : readerFutures) {
                f.get();
            }
        } finally {
            pool.shutdownNow();
        }
        String last = service.getError().orElse(null);
        if (last != null) {
            collected.add(last);
        }

        for (int t = 1; t <= writers; t++) {
            for (int i = 1; i <= errorsPerWriter; i++) {
                String token = "<w" + t + "e" + i + ">";
                int n = 0;
                for (String read : collected) {
                    n += occurrences(read, token);
                }
                assertEquals(1, n, "token " + token + " read " + n + " times");
            }
        }
    }

    @Test
    @DisplayName("more than 20 pending errors keep the newest 20 and count the dropped")
    void moreThanTwentyPendingErrors() throws Exception {
        AbstractOdpService<?, ?, ?> service = newService();

        for (int i = 1; i <= 25; i++) {
            service.setError("<e" + i + ">");
        }
        String read = service.getError().orElseThrow();

        assertNotNull(read);
        assertTrue(read.startsWith("(5 earlier errors dropped)"), "read lacks the dropped line: " + read);
        for (int i = 6; i <= 25; i++) {
            assertTrue(read.contains("<e" + i + ">"), "read lacks <e" + i + ">: " + read);
        }
        for (int i = 1; i <= 5; i++) {
            assertFalse(read.contains("<e" + i + ">"), "read holds dropped <e" + i + ">: " + read);
        }
    }

    private static int occurrences(String text, String token) {
        int n = 0;
        int from = text.indexOf(token);
        while (from >= 0) {
            n++;
            from = text.indexOf(token, from + token.length());
        }
        return n;
    }
}
