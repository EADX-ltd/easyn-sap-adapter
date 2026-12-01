package com.eadx.bol.odptokafka.adapter.retry;

import com.eadx.bol.odptokafka.common.exception.BolUpstreamUnavailableException;
import com.eadx.bol.odptokafka.common.retry.BolRecoveryCallback;
import org.springframework.retry.RetryContext;
import org.springframework.stereotype.Component;

/**
 * Recovery for the SAP connection retry: once the retry policy gives up, the last error is rethrown so that
 * the caller (the start-up future in {@code OdpCoordinator}) sees the failure instead of a normal return.
 */
@Component
public class SapRecoveryCallback implements BolRecoveryCallback {

    @Override
    public Object recover(RetryContext context) {
        Throwable last = context.getLastThrowable();
        throw new BolUpstreamUnavailableException("SAP connection retries exhausted after " + context.getRetryCount() + " attempts: "
                + (last == null ? "no error recorded" : last.getMessage()), last);
    }

}
