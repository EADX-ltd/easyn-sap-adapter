package com.eadx.bol.odptokafka.adapter.retry;

import java.io.Serial;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.retry.policy.SimpleRetryPolicy;
import org.springframework.stereotype.Component;

/** The SAP retry policy: a SAP call is tried as often as {@link SapRetryProperties#maxAttempts()} says. */
@Component
@EnableConfigurationProperties(SapRetryProperties.class)
public class SapRetryPolicyImpl extends SimpleRetryPolicy implements SapRetryPolicy {

    @Serial
    private static final long serialVersionUID = 1L;

    /**
     * Creates the policy with the configured number of attempts.
     *
     * @param properties the SAP retry settings
     */
    public SapRetryPolicyImpl(SapRetryProperties properties) {
        super(properties.maxAttempts());
    }

}
