package com.eadx.bol.odptokafka.app.odp;

import com.eadx.bol.odptokafka.common.configuration.BolRetryConfiguration;
import com.eadx.bol.odptokafka.common.exception.BolUpstreamUnavailableException;
import com.eadx.bol.odptokafka.adapter.odp.OdpDataProvider;
import com.eadx.bol.odptokafka.adapter.odp.OdpCoordinator;
import com.eadx.bol.odptokafka.adapter.odp.impl.JcoLogonConfiguration;
import com.eadx.bol.odptokafka.adapter.odp.impl.OdpDataProviderImpl;
import com.eadx.bol.odptokafka.adapter.retry.SapBackoffPolicy;
import com.eadx.bol.odptokafka.adapter.retry.SapRecoveryCallback;
import com.eadx.bol.odptokafka.adapter.retry.SapRetryPolicy;
import com.eadx.bol.odptokafka.app.replay.NativeJcoLibrary;
import com.eadx.bol.odptokafka.app.SapPlaceholders;
import com.sap.conn.jco.JCoException;
import java.io.Serial;
import org.apache.commons.lang3.exception.ExceptionUtils;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.autoconfigure.availability.ApplicationAvailabilityAutoConfiguration;
import org.springframework.boot.availability.ApplicationAvailability;
import org.springframework.boot.availability.AvailabilityChangeEvent;
import org.springframework.boot.availability.ReadinessState;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.ApplicationListener;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.retry.RetryContext;
import org.springframework.retry.backoff.NoBackOffPolicy;
import org.springframework.retry.policy.SimpleRetryPolicy;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static java.util.concurrent.TimeUnit.SECONDS;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The SAP start-up recovery as one chain: the coordinator opens the connection in the background through the real
 * {@link OdpDataProviderImpl} (a {@code @Configuration} bean), the retry aspect retries the logon as a short test policy
 * allows, the recovery callback fails the start-up future and the application refuses traffic. The logon fails inside
 * SAP's JCo library itself: no application server host is configured, so JCo rejects the destination locally and no
 * SAP system is called.
 */
@ExtendWith(NativeJcoLibrary.class)
class SapStartupRecoveryContextTest {

    private static final int MAX_ATTEMPTS = 3;

    private final ApplicationContextRunner runner = new ApplicationContextRunner()
            .withConfiguration(AutoConfigurations.of(ApplicationAvailabilityAutoConfiguration.class))
            .withUserConfiguration(BolRetryConfiguration.class, ShortRetry.class, JcoLogonConfiguration.class,
                    OdpDataProviderImpl.class, SapRecoveryCallback.class, OdpCoordinator.class)
            .withPropertyValues(
                    "odp.services.enabled=true",
                    "jco.client.client=000",
                    "jco.client.user=TESTUSER",
                    "jco.client.passwd=test-secret",
                    "jco.client.lang=EN",
                    "jco.client.sysnr=00",
                    "jco.client.r3name=TST",
                    SapPlaceholders.NO_HOST,
                    "odp.connection.wait.ms=100");

    @Test
    @DisplayName("a SAP logon that always fails is retried as the policy allows through the retry aspect and the application refuses traffic")
    void logonFailureIsRetriedThroughTheAspectAndRefusesTraffic() {
        runner.run(context -> {
            ReadinessRecorder recorder = context.getBean(ReadinessRecorder.class);
            CountingSapRetryPolicy policy = context.getBean(CountingSapRetryPolicy.class);

            assertTrue(recorder.latch.await(10, SECONDS), "readiness event REFUSING_TRAFFIC published");
            assertEquals(ReadinessState.REFUSING_TRAFFIC,
                    context.getBean(ApplicationAvailability.class).getReadinessState(), "application readiness state");
            assertEquals(MAX_ATTEMPTS, policy.attempts.get(), "logon attempts recorded by the SAP retry policy");
            assertTrue(ExceptionUtils.indexOfType(policy.last.get(), JCoException.class) >= 0,
                    "last logon failure is caused by JCo");

            // Once the retries are exhausted the caller sees an upstream-unavailable failure.
            RuntimeException exhausted = assertThrows(RuntimeException.class,
                    context.getBean(OdpDataProvider.class)::initConnection, "exhausted logon retries fail the caller");
            assertInstanceOf(BolUpstreamUnavailableException.class, exhausted, "exhausted logon retries failure type");
            assertTrue(exhausted.getMessage().startsWith("SAP connection retries exhausted"), exhausted.getMessage());
        });
    }

    @Configuration(proxyBeanMethods = false)
    static class ShortRetry {

        @Bean
        CountingSapRetryPolicy countingSapRetryPolicy() {
            return new CountingSapRetryPolicy();
        }

        @Bean
        NoWaitSapBackoff noWaitSapBackoff() {
            return new NoWaitSapBackoff();
        }

        @Bean
        ReadinessRecorder readinessRecorder() {
            return new ReadinessRecorder();
        }
    }

    static class CountingSapRetryPolicy extends SimpleRetryPolicy implements SapRetryPolicy {

        @Serial
        private static final long serialVersionUID = 1L;

        final AtomicInteger attempts = new AtomicInteger();
        final AtomicReference<Throwable> last = new AtomicReference<>();

        CountingSapRetryPolicy() {
            super(MAX_ATTEMPTS);
        }

        @Override
        public void registerThrowable(RetryContext context, Throwable throwable) {
            super.registerThrowable(context, throwable);
            attempts.incrementAndGet();
            last.set(throwable);
        }
    }

    static class NoWaitSapBackoff extends NoBackOffPolicy implements SapBackoffPolicy {
    }

    static class ReadinessRecorder implements ApplicationListener<AvailabilityChangeEvent<?>> {

        final CountDownLatch latch = new CountDownLatch(1);

        @Override
        public void onApplicationEvent(AvailabilityChangeEvent<?> event) {
            if (event.getState() == ReadinessState.REFUSING_TRAFFIC) {
                latch.countDown();
            }
        }
    }
}
