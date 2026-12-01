package com.eadx.bol.odptokafka.app.replay;

import com.eadx.bol.odptokafka.adapter.service.base.AbstractOdpService;

/**
 * What a test hooks onto each table service a replay builds: {@link OdpReplayRig} hands each service it builds to the
 * table hook of its {@link OdpReplayRig.Ports}, which registers whatever further collaborators the test needs for that
 * table. The rig itself names no hook implementation; a test that needs one passes it in.
 */
public interface ReplayTableHook {

    /** Attaches this hook to {@code service}, the service the rig has just built and bound. */
    void attach(AbstractOdpService<?, ?, ?> service);
}
