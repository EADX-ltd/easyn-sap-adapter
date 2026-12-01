package com.eadx.bol.odptokafka.adapter.service.base;

import com.eadx.bol.odptokafka.adapter.service.base.OdpService.ExtractionMode;

import java.util.List;
import java.util.concurrent.locks.ReentrantLock;

/**
 * Test access to the non-public parts of {@link AbstractOdpService}: tests in other packages reach
 * the table lock, {@code loadInternal} and the open pointers through it, without reflection. Passing a Mockito
 * {@code doReturn(..).when(..)} or {@code verify(..)} result as the service stubs or verifies {@code loadInternal}.
 */
public final class OdpServiceTestAccess {

    private OdpServiceTestAccess() {
    }

    public static ReentrantLock tableLock(AbstractOdpService<?, ?, ?> service) {
        return service.tableLock();
    }

    public static long loadInternal(AbstractOdpService<?, ?, ?> service, ExtractionMode mode) {
        return service.loadInternal(mode);
    }

    /** The pointers the service opened and has not closed yet. */
    public static List<String> openedConnections(AbstractOdpService<?, ?, ?> service) {
        return service.openedConnections();
    }
}
