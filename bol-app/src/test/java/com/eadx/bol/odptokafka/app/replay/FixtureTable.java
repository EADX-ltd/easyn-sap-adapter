package com.eadx.bol.odptokafka.app.replay;

import com.eadx.bol.odptokafka.adapter.odp.OdpDataProvider;
import com.eadx.bol.odptokafka.adapter.service.base.AbstractOdpService;
import com.eadx.bol.odptokafka.adapter.service.base.OdpService;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.UnaryOperator;

/**
 * One table's real service ({@link OdpReplayRig}) over the replay of its recorded ODP calls, with the rows those calls
 * hold: the table a slot or monitoring test runs a load of. {@code recording} is the directory of the recorded calls.
 */
public record FixtureTable(String name, OdpReplayRig rig, ReplayOdpDataProvider replay, long rows, Path recording) {

    private static final String RESET = "RODPS_REPL_ODP_RESET";

    /**
     * A full load as the slot runs it, over the calls recorded in {@code recording}: the recorded calls without RESET,
     * the extraction mode stated as F.
     */
    public static FixtureTable fullLoad(Path recording, String table, OdpReplayRig.Ports ports) throws Exception {
        return fullLoad(recording, table, ports, UnaryOperator.identity());
    }

    /**
     * As {@link #fullLoad(Path, String, OdpReplayRig.Ports)}, with the replayed provider passed through {@code wrap}
     * first.
     */
    public static FixtureTable fullLoad(Path recording, String table, OdpReplayRig.Ports ports,
                                        UnaryOperator<OdpDataProvider> wrap) throws Exception {
        List<OdpCallRecords.Call> calls = withoutReset(recording);
        ReplayOdpDataProvider replay = new ReplayOdpDataProvider(calls);
        replay.setAllowedModeOverride("F");
        return of(recording, table, calls, replay, ports, wrap);
    }

    /**
     * A delta load as the slot DELTA command or the monitor repair runs it, over the calls recorded in
     * {@code recording}: {@code resetDelta()} and then a mode-D load, so the recorded calls keep their RESET, in the
     * recorded extraction mode.
     */
    public static FixtureTable slotDeltaLoad(Path recording, String table, OdpReplayRig.Ports ports)
            throws Exception {
        return slotDeltaLoad(recording, table, ports, UnaryOperator.identity());
    }

    /**
     * As {@link #slotDeltaLoad(Path, String, OdpReplayRig.Ports)}, with the replayed provider passed through
     * {@code wrap} first.
     */
    public static FixtureTable slotDeltaLoad(Path recording, String table, OdpReplayRig.Ports ports,
                                             UnaryOperator<OdpDataProvider> wrap) throws Exception {
        List<OdpCallRecords.Call> calls = OdpCallRecords.calls(recording);
        return of(recording, table, calls, new ReplayOdpDataProvider(calls), ports, wrap);
    }

    /**
     * A delta load as the plain scheduler tick ({@code BaseSchedulerTask}'s {@code tryLoadBatches(D)}) runs it, over
     * the calls recorded in {@code recording}: no queued wrapper, so the recorded calls without RESET, recorded mode,
     * the provider passed through {@code wrap}.
     */
    public static FixtureTable tickDeltaLoad(Path recording, String table, OdpReplayRig.Ports ports,
                                             UnaryOperator<OdpDataProvider> wrap) throws Exception {
        List<OdpCallRecords.Call> calls = withoutReset(recording);
        return of(recording, table, calls, new ReplayOdpDataProvider(calls), ports, wrap);
    }

    private static List<OdpCallRecords.Call> withoutReset(Path recording) throws Exception {
        return OdpCallRecords.calls(recording).stream().filter(c -> !c.function().equals(RESET)).toList();
    }

    private static FixtureTable of(Path recording, String table, List<OdpCallRecords.Call> calls,
                                   ReplayOdpDataProvider replay, OdpReplayRig.Ports ports,
                                   UnaryOperator<OdpDataProvider> wrap) throws Exception {
        OdpReplayRig rig = OdpReplayRig.of(table, wrap.apply(replay.provider()),
                OdpReplayRig.recordedPackageSize(calls), ports);
        return new FixtureTable(table, rig, replay, OdpCallRecords.rows(calls).size(), recording);
    }

    /**
     * {@code delegate} behind a provider that runs {@code beforeEachCall} before every call it passes on; a hook
     * that throws fails the call as SAP would.
     */
    public static OdpDataProvider beforeEachCall(OdpDataProvider delegate, Runnable beforeEachCall) {
        return (OdpDataProvider) Proxy.newProxyInstance(OdpDataProvider.class.getClassLoader(),
                new Class<?>[]{OdpDataProvider.class}, (proxy, method, args) -> {
                    if (method.getDeclaringClass() != Object.class) {
                        beforeEachCall.run();
                    }
                    try {
                        return method.invoke(delegate, args);
                    } catch (InvocationTargetException e) {
                        throw e.getCause();
                    }
                });
    }

    /**
     * A provider that passes every call on to the one {@code current} holds at the time of the call: a service built
     * over it loads again from whatever replay the test puts into {@code current}.
     */
    public static OdpDataProvider switchable(AtomicReference<OdpDataProvider> current) {
        return (OdpDataProvider) Proxy.newProxyInstance(OdpDataProvider.class.getClassLoader(),
                new Class<?>[]{OdpDataProvider.class}, (proxy, method, args) -> {
                    try {
                        return method.invoke(current.get(), args);
                    } catch (InvocationTargetException e) {
                        throw e.getCause();
                    }
                });
    }

    /**
     * A fresh replay of the table's recorded delta load past its RESET, in the recorded extraction mode, as the plain
     * scheduler tick runs it: one more delta load ({@code loadBatches(D)}) of the same service with no queued wrapper,
     * whose subscription a load does not reset.
     */
    public OdpDataProvider tickDeltaReplay() throws Exception {
        return new ReplayOdpDataProvider(withoutReset(recording)).provider();
    }

    /**
     * A fresh replay of the table's recorded delta load with its RESET, in the recorded extraction mode, as the slot
     * DELTA command or the monitor repair runs it: {@code resetDelta()} and then {@code loadBatches(D)} running the
     * queued wrapper. Its {@code asked} lists the functions the load asked, in order.
     */
    public ReplayOdpDataProvider slotDeltaReplay() throws Exception {
        return new ReplayOdpDataProvider(OdpCallRecords.calls(recording));
    }

    /** The table's real service. */
    public AbstractOdpService<?, ?, ?> service() {
        return rig.service();
    }

    /** The table's real service as the {@link OdpService} a table catalog holds. */
    @SuppressWarnings("unchecked") // reason: every table's service is keyed by its String record key
    public OdpService<String, ?, ?> odpService() {
        return (OdpService<String, ?, ?>) rig.service();
    }

    /** The Kafka template the table's producer sends to. */
    public CollectingKafkaTemplate template() {
        return rig.template();
    }
}
