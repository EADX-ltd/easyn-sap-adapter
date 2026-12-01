package com.eadx.bol.odptokafka.common.retry.aspect;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

import com.eadx.bol.odptokafka.common.configuration.BolRetryConfiguration;
import com.eadx.bol.odptokafka.common.retry.BolRetryPolicy;
import com.eadx.bol.odptokafka.common.retry.annotation.BolRetry;
import com.eadx.bol.odptokafka.common.retry.aspect.BolRetryAspectTest.NoWait;
import java.io.Serial;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.EnableAspectJAutoProxy;
import org.springframework.context.annotation.Import;
import org.springframework.retry.policy.SimpleRetryPolicy;
import org.springframework.test.context.junit.jupiter.SpringJUnitConfig;

/**
 * Two overloads of one method name, each with its own {@code @BolRetry} policy, retry under their own policies: a
 * bean woven by {@link BolRetryConfiguration}, called through its class proxy. Nothing is mocked.
 */
@SpringJUnitConfig(BolRetryAspectOverloadTest.Config.class)
class BolRetryAspectOverloadTest {

    @Autowired
    Overloads overloads;

    @Test
    @DisplayName("L1-07 each @BolRetry overload retries under its own policy")
    void eachOverloadRetriesUnderItsOwnPolicy() {
        overloads.reset();

        String single = overloads.call("in");
        String pair = overloads.call("in", 1);

        assertAll(
                () -> assertEquals(2, overloads.singleCalls(), "call(String): attempt count"),
                () -> assertEquals(4, overloads.pairCalls(), "call(String,int): attempt count"),
                () -> assertNull(single, "call(String): default recovery value"),
                () -> assertNull(pair, "call(String,int): default recovery value"));
    }

    @Configuration
    @Import(BolRetryConfiguration.class)
    @EnableAspectJAutoProxy(proxyTargetClass = true)
    static class Config {

        @Bean
        TwoAttempts twoAttempts() {
            return new TwoAttempts();
        }

        @Bean
        FourAttempts fourAttempts() {
            return new FourAttempts();
        }

        @Bean
        NoWait noWait() {
            return new NoWait();
        }

        @Bean
        Overloads overloads() {
            return new Overloads();
        }
    }

    /** Two attempts. */
    static class TwoAttempts extends SimpleRetryPolicy implements BolRetryPolicy {

        @Serial
        private static final long serialVersionUID = 1L;

        TwoAttempts() {
            super(2);
        }
    }

    /** Four attempts. */
    static class FourAttempts extends SimpleRetryPolicy implements BolRetryPolicy {

        @Serial
        private static final long serialVersionUID = 1L;

        FourAttempts() {
            super(4);
        }
    }

    static class Overloads {

        int singleCalls;
        int pairCalls;

        // Read and reset through methods: the test holds the class proxy, whose own fields stay unset.
        public void reset() {
            singleCalls = 0;
            pairCalls = 0;
        }

        public int singleCalls() {
            return singleCalls;
        }

        public int pairCalls() {
            return pairCalls;
        }

        @BolRetry(retryPolicy = TwoAttempts.class, backOffPolicy = NoWait.class)
        public String call(String in) {
            singleCalls++;
            throw new IllegalStateException("transient");
        }

        @BolRetry(retryPolicy = FourAttempts.class, backOffPolicy = NoWait.class)
        public String call(String in, int n) {
            pairCalls++;
            throw new IllegalStateException("transient");
        }
    }
}
