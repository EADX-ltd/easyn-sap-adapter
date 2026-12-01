package com.eadx.bol.odptokafka.adapter.odp.impl;

import com.eadx.bol.odptokafka.common.exception.BolRuntimeException;
import com.eadx.bol.odptokafka.adapter.odp.OdpDataProvider;
import com.sap.conn.jco.JCoDestination;
import com.sap.conn.jco.JCoRepository;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Named;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.springframework.core.env.MutablePropertySources;
import org.springframework.core.env.PropertySourcesPropertyResolver;

import java.lang.reflect.Proxy;
import java.time.Duration;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.LockSupport;
import java.util.function.LongFunction;
import java.util.stream.Stream;

import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * A caller that asks the provider, with either logon, for the destination or the repository before the
 * connection is open waits for it, up to the stated limit, and otherwise gets a clear error.
 * The provider is built with its constructor (no Spring, no retry aspect); the connection
 * is "opened" by the test through {@code connectionOpened}, so JCo never connects anywhere.
 * Destination and repository are {@link Proxy} instances of the JCo interfaces.
 */
class OdpConnectionWaitTest {

    private static final long LONG_LIMIT_MS = 5000;
    private static final long SHORT_LIMIT_MS = 200;
    private static final long RETURN_WITHIN_S = 2;

    private final ExecutorService caller = Executors.newSingleThreadExecutor();

    /** A provider under test plus the way the test opens its connection. */
    private interface Subject {
        OdpDataProvider provider();

        void open(JCoDestination destination, JCoRepository repository);
    }

    static Stream<Named<LongFunction<Subject>>> providers() {
        return Stream.of(
                Named.of("application-server logon", limitMs -> {
                    OdpDataProviderImpl p = provider(new JcoLogon.ApplicationServer("ashost.invalid"), limitMs);
                    return subject(p, p::connectionOpened);
                }),
                Named.of("message-server logon", limitMs -> {
                    OdpDataProviderImpl p = provider(new JcoLogon.MessageServer("mshost.invalid", "sapmsTST", "PUBLIC"), limitMs);
                    return subject(p, p::connectionOpened);
                }));
    }

    /** A provider built by its Spring constructor from the settings records, with no optional settings. */
    private static OdpDataProviderImpl provider(JcoLogon logon, long limitMs) {
        return new OdpDataProviderImpl(
                new JcoClientProperties("001", "TESTUSER", "test-secret", "EN", "00", "TST", null, null, null, null),
                logon,
                new OdpProperties(new OdpProperties.Connection(new OdpProperties.Wait(limitMs)),
                        new OdpProperties.Load(null), new OdpProperties.Services(null)),
                new PropertySourcesPropertyResolver(new MutablePropertySources()));
    }

    private interface Opener {
        void open(JCoDestination destination, JCoRepository repository);
    }

    private static Subject subject(OdpDataProvider provider, Opener opener) {
        return new Subject() {
            @Override
            public OdpDataProvider provider() {
                return provider;
            }

            @Override
            public void open(JCoDestination destination, JCoRepository repository) {
                opener.open(destination, repository);
            }
        };
    }

    @AfterEach
    void stopCaller() {
        caller.shutdownNow();
    }

    @ParameterizedTest(name = "{displayName} ({0})")
    @MethodSource("providers")
    @DisplayName("L3-13 an early call waits and gets the destination once the connection opens")
    void earlyCall_waitsAndGetsTheDestinationOnceOpen(LongFunction<Subject> factory) throws Exception {
        Subject subject = factory.apply(LONG_LIMIT_MS);
        JCoDestination destination = proxy(JCoDestination.class, "stated destination");
        JCoRepository repository = proxy(JCoRepository.class, "stated repository");

        AtomicReference<Thread> callerRef = new AtomicReference<>();
        Future<JCoDestination> early = caller.submit(() -> {
            callerRef.set(Thread.currentThread());
            return subject.provider().getDestination();
        });
        await("getDestination caller parked or returned")
                .atMost(Duration.ofMillis(LONG_LIMIT_MS))
                .until(() -> early.isDone() || waiting(callerRef.get()));
        boolean returnedBeforeOpen = early.isDone();
        subject.open(destination, repository);

        JCoDestination got = early.get(RETURN_WITHIN_S, TimeUnit.SECONDS);
        assertAll(
                () -> assertFalse(returnedBeforeOpen, "getDestination returned before the connection opened"),
                () -> assertSame(destination, got, "getDestination after the connection opened"),
                () -> assertSame(repository, subject.provider().getJCoRepository(), "getJCoRepository after the connection opened"));
    }

    @ParameterizedTest(name = "{displayName} ({0})")
    @MethodSource("providers")
    @DisplayName("L3-13 an early call fails clearly when the connection does not open in time")
    void earlyCall_failsClearlyWhenNotOpenInTime(LongFunction<Subject> factory) {
        Subject subject = factory.apply(SHORT_LIMIT_MS);

        BolRuntimeException destinationError = assertThrows(BolRuntimeException.class,
                () -> subject.provider().getDestination(), "getDestination before the connection opened");
        BolRuntimeException repositoryError = assertThrows(BolRuntimeException.class,
                () -> subject.provider().getJCoRepository(), "getJCoRepository before the connection opened");
        assertAll(
                () -> assertTrue(destinationError.getMessage().contains("not open yet"),
                        "getDestination error message lacks 'not open yet'"),
                () -> assertTrue(repositoryError.getMessage().contains("not open yet"),
                        "getJCoRepository error message lacks 'not open yet'"));
    }

    /** What an interrupted caller saw: the error it caught and its interrupt flag read inside the catch. */
    private record Interrupted(BolRuntimeException error, boolean flagAfter) {
    }

    @ParameterizedTest(name = "{displayName} ({0})")
    @MethodSource("providers")
    @DisplayName("an early call interrupted while waiting fails with the interrupt as cause and keeps the interrupt flag")
    void earlyCall_interrupted_failsWithCauseAndKeepsFlag(LongFunction<Subject> factory) throws Exception {
        Subject subject = factory.apply(LONG_LIMIT_MS);

        AtomicReference<Thread> callerRef = new AtomicReference<>();
        Future<Interrupted> early = caller.submit(() -> {
            callerRef.set(Thread.currentThread());
            try {
                subject.provider().getDestination();
                return new Interrupted(null, Thread.currentThread().isInterrupted());
            } catch (BolRuntimeException e) {
                return new Interrupted(e, Thread.currentThread().isInterrupted());
            }
        });
        await("getDestination caller parked on the connection latch")
                .atMost(Duration.ofMillis(LONG_LIMIT_MS))
                .until(() -> waiting(callerRef.get()));
        callerRef.get().interrupt();

        Interrupted outcome = early.get(RETURN_WITHIN_S, TimeUnit.SECONDS);
        BolRuntimeException error = outcome.error();
        assertAll(
                () -> assertNotNull(error, "getDestination after the interrupt threw no BolRuntimeException"),
                () -> assertEquals("Interrupted while waiting for the SAP connection to open", error.getMessage(),
                        "message of the interrupted-wait error"),
                () -> assertInstanceOf(InterruptedException.class, error.getCause(), "cause of the interrupted-wait error"),
                () -> assertTrue(outcome.flagAfter(), "caller's interrupt flag after the interrupted wait"));
    }

    private static boolean waiting(Thread thread) {
        if (thread == null || thread.getState() != Thread.State.TIMED_WAITING) {
            return false;
        }
        // The latch's Sync is the park blocker of CountDownLatch.await; Thread.sleep sets no blocker.
        Object blocker = LockSupport.getBlocker(thread);
        return blocker != null && blocker.getClass().getEnclosingClass() == CountDownLatch.class;
    }

    private static <T> T proxy(Class<T> type, String name) {
        Object proxy = Proxy.newProxyInstance(type.getClassLoader(), new Class<?>[]{type}, (self, method, args) ->
                switch (method.getName()) {
                    case "toString" -> name;
                    case "hashCode" -> System.identityHashCode(self);
                    case "equals" -> self == args[0];
                    default -> throw new UnsupportedOperationException(name + " does not answer " + method.getName());
                });
        return type.cast(proxy);
    }
}
