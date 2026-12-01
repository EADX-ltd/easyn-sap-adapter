package com.eadx.bol.odptokafka.common.retry.aspect;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.eadx.bol.odptokafka.common.configuration.BolRetryConfiguration;
import com.eadx.bol.odptokafka.common.exception.BolRuntimeConditionException;
import com.eadx.bol.odptokafka.common.retry.BolBackOffPolicy;
import com.eadx.bol.odptokafka.common.retry.BolRecoveryCallback;
import com.eadx.bol.odptokafka.common.retry.BolRetryListener;
import com.eadx.bol.odptokafka.common.retry.BolRetryPolicy;
import com.eadx.bol.odptokafka.common.retry.annotation.BolRetry;
import com.eadx.bol.odptokafka.common.retry.annotation.BolRetryCondition;
import com.eadx.bol.odptokafka.common.retry.pregenerated.LoggingRetryListener;
import java.io.Serial;
import java.util.Map;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.EnableAspectJAutoProxy;
import org.springframework.context.annotation.Import;
import org.springframework.retry.RetryCallback;
import org.springframework.retry.RetryContext;
import org.springframework.retry.backoff.NoBackOffPolicy;
import org.springframework.retry.policy.SimpleRetryPolicy;
import org.springframework.retry.support.RetryTemplate;
import org.springframework.test.context.junit.jupiter.SpringJUnitConfig;

/**
 * The retry annotation and the condition aspect, in the smallest Spring slice that weaves them:
 * {@link BolRetryConfiguration} plus test beans. Nothing is mocked.
 */
@SpringJUnitConfig(BolRetryAspectTest.Config.class)
class BolRetryAspectTest {

    private static final String CONDITION = "probe-connection";

    @Autowired
    Flaky flaky;

    @Autowired
    Guarded guarded;

    @Autowired
    RecordingListener listener;

    @Autowired
    Recovered recovered;

    @Autowired
    RetryCache retryCache;

    @BeforeEach
    void resetCounters() {
        flaky.reset();
        listener.opens = 0;
        listener.errors = 0;
        listener.closes = 0;
        listener.lastCloseThrowable = null;
        recovered.calls = 0;
    }

    @Test
    @DisplayName("L1-07 retries until success within the policy and calls its listeners")
    void retriesUntilSuccess() {
        assertEquals("done", flaky.failTwice());

        assertEquals(3, flaky.calls());
        assertEquals(1, listener.opens);
        assertEquals(2, listener.errors);
        assertEquals(1, listener.closes);
        assertNull(listener.lastCloseThrowable);
        assertEquals(0, recovered.calls);
    }

    @Test
    @DisplayName("L1-07 stops after the policy's attempts and returns the recovery value")
    void exhaustedCallIsRecovered() {
        assertEquals("recovered", flaky.alwaysFail());

        assertEquals(3, flaky.calls());
        assertEquals(1, recovered.calls);
        assertEquals(3, listener.errors);
        assertEquals(1, listener.closes);
        assertNotNull(listener.lastCloseThrowable);
    }

    @Test
    @DisplayName("L1-07 stops at once on an error the policy refuses")
    void refusedErrorStopsAtOnce() {
        assertEquals("recovered", flaky.failFatal());

        assertEquals(1, flaky.calls());
        assertEquals(1, recovered.calls);
    }

    @Test
    @DisplayName("L1-07 an Error inside @BolRetry propagates unchanged and is not retried")
    void errorIsNotRetried() {
        assertSame(Flaky.HALT, assertThrows(Error.class, flaky::failWithError));

        assertEquals(1, flaky.calls());
        assertEquals(0, recovered.calls);
        assertEquals(1, listener.errors);
    }

    @Test
    @DisplayName("L1-07 without a recovery callback an exhausted call returns null")
    void defaultRecoveryReturnsNull() {
        assertNull(flaky.alwaysFailDefaultRecovery());

        assertEquals(3, flaky.calls());
    }

    @Test
    @DisplayName("L1-07 a condition call fails fast while the retried call is in flight and passes afterwards")
    void conditionFailsFastWhileInFlight() {
        assertEquals("after", flaky.callGuardedThenSucceed());

        BolRuntimeConditionException failure =
                assertInstanceOf(BolRuntimeConditionException.class, flaky.guardedFailure());
        assertEquals("Call to fetch failed. Condition matched: probe-connection", failure.getMessage());
        assertEquals("fetched", guarded.fetch());
        assertFalse(retryCache.containsCondition(CONDITION));
    }

    @Test
    @DisplayName("L1-07 the retry template is cached per method")
    void templateIsCachedPerMethod() {
        String key = Flaky.class.getName() + ".failTwice()";

        flaky.failTwice();
        RetryTemplate first = retryCache.getRetryTemplate(key);
        flaky.failTwice();

        assertNotNull(first);
        assertSame(first, retryCache.getRetryTemplate(key));
    }

    @Configuration
    @Import(BolRetryConfiguration.class)
    @EnableAspectJAutoProxy(proxyTargetClass = true)
    static class Config {

        @Bean
        ThreeAttempts threeAttempts() {
            return new ThreeAttempts();
        }

        @Bean
        ThreeAttemptsOfAnything threeAttemptsOfAnything() {
            return new ThreeAttemptsOfAnything();
        }

        @Bean
        NoWait noWait() {
            return new NoWait();
        }

        @Bean
        RecordingListener recordingListener() {
            return new RecordingListener();
        }

        @Bean
        Recovered recovered() {
            return new Recovered();
        }

        @Bean
        Guarded guarded() {
            return new Guarded();
        }

        @Bean
        Flaky flaky(Guarded guarded) {
            return new Flaky(guarded);
        }
    }

    /** Three attempts; an error whose message contains {@code fatal} is not retried. */
    static class ThreeAttempts extends SimpleRetryPolicy implements BolRetryPolicy {

        @Serial
        private static final long serialVersionUID = 1L;

        ThreeAttempts() {
            super(3);
        }

        @Override
        public boolean canRetry(RetryContext context) {
            Throwable last = context.getLastThrowable();
            if (last != null && last.getMessage() != null && last.getMessage().contains("fatal")) {
                return false;
            }
            return super.canRetry(context);
        }
    }

    /** Three attempts at any throwable, an Error included: only the aspect can stop an Error being retried. */
    static class ThreeAttemptsOfAnything extends SimpleRetryPolicy implements BolRetryPolicy {

        @Serial
        private static final long serialVersionUID = 1L;

        ThreeAttemptsOfAnything() {
            super(3, Map.of(Throwable.class, true));
        }
    }

    static class NoWait extends NoBackOffPolicy implements BolBackOffPolicy {
    }

    static class RecordingListener implements BolRetryListener {

        int opens;
        int errors;
        int closes;
        Throwable lastCloseThrowable;

        @Override
        public <T, E extends Throwable> boolean open(RetryContext context, RetryCallback<T, E> callback) {
            opens++;
            return true;
        }

        @Override
        public <T, E extends Throwable> void onError(RetryContext context, RetryCallback<T, E> callback,
                Throwable throwable) {
            errors++;
        }

        @Override
        public <T, E extends Throwable> void close(RetryContext context, RetryCallback<T, E> callback,
                Throwable throwable) {
            closes++;
            lastCloseThrowable = throwable;
        }
    }

    static class Recovered implements BolRecoveryCallback {

        int calls;

        @Override
        public Object recover(RetryContext context) {
            calls++;
            return "recovered";
        }
    }

    static class Guarded {

        @BolRetryCondition(condition = CONDITION)
        public String fetch() {
            return "fetched";
        }
    }

    static class Flaky {

        static final Error HALT = new Error("halt");

        private final Guarded guarded;
        int calls;
        RuntimeException guardedFailure;

        Flaky(Guarded guarded) {
            this.guarded = guarded;
        }

        // Read and reset through methods: the test holds the class proxy, whose own fields stay unset.
        public void reset() {
            calls = 0;
            guardedFailure = null;
        }

        public int calls() {
            return calls;
        }

        public RuntimeException guardedFailure() {
            return guardedFailure;
        }

        @BolRetry(retryPolicy = ThreeAttempts.class, backOffPolicy = NoWait.class,
                recoveryCallback = Recovered.class,
                retryListeners = {RecordingListener.class, LoggingRetryListener.class})
        public String failTwice() {
            calls++;
            if (calls <= 2) {
                throw new IllegalStateException("transient");
            }
            return "done";
        }

        @BolRetry(retryPolicy = ThreeAttempts.class, backOffPolicy = NoWait.class,
                recoveryCallback = Recovered.class,
                retryListeners = {RecordingListener.class, LoggingRetryListener.class})
        public String alwaysFail() {
            calls++;
            throw new IllegalStateException("transient");
        }

        @BolRetry(retryPolicy = ThreeAttempts.class, backOffPolicy = NoWait.class,
                recoveryCallback = Recovered.class,
                retryListeners = {RecordingListener.class, LoggingRetryListener.class})
        public String failFatal() {
            calls++;
            throw new IllegalStateException("fatal");
        }

        @BolRetry(retryPolicy = ThreeAttemptsOfAnything.class, backOffPolicy = NoWait.class,
                recoveryCallback = Recovered.class,
                retryListeners = {RecordingListener.class})
        public String failWithError() {
            calls++;
            throw HALT;
        }

        @BolRetry(retryPolicy = ThreeAttempts.class, backOffPolicy = NoWait.class)
        public String alwaysFailDefaultRecovery() {
            calls++;
            throw new IllegalStateException("transient");
        }

        @BolRetry(retryPolicy = ThreeAttempts.class, backOffPolicy = NoWait.class, condition = CONDITION)
        public String callGuardedThenSucceed() {
            calls++;
            try {
                guarded.fetch();
            } catch (RuntimeException e) {
                guardedFailure = e;
            }
            return "after";
        }
    }
}
