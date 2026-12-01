package com.eadx.bol.odptokafka.common.util;

import java.net.NetworkInterface;
import java.net.SocketException;
import java.security.SecureRandom;
import java.time.Clock;
import java.util.Objects;
import java.util.concurrent.Callable;
import java.util.function.IntSupplier;
import java.util.stream.Stream;
import lombok.extern.slf4j.Slf4j;

/**
 * Generates unique, increasing 63-bit ids: 41 bits of milliseconds since 2015-01-01T00:00:00Z, a 10-bit node id and a
 * 12-bit sequence. When the clock steps back by at most {@link #MAX_CLOCK_REGRESSION_MS} ms, ids continue on the last
 * timestamp; a larger step back makes {@link #generate()} throw an {@link IllegalStateException} naming the regression.
 */
@Slf4j
public class IdGenerator {

    /** The largest backward clock step, in milliseconds, that {@link #generate()} bridges instead of failing. */
    static final long MAX_CLOCK_REGRESSION_MS = 5_000L;

    private static final int NODE_ID_BITS = 10;
    private static final int SEQUENCE_BITS = 12;

    private static final int MAX_NODE_ID = (int) (Math.pow(2, NODE_ID_BITS) - 1);
    private static final int MAX_SEQUENCE = (int) (Math.pow(2, SEQUENCE_BITS) - 1);

    // Custom Epoch (January 1, 2015 Midnight UTC = 2015-01-01T00:00:00Z)
    private static final long CUSTOM_EPOCH = 1420070400000L;

    private final int nodeId;
    private final Clock clock;

    // guarded by this: only the synchronized generate() reads and writes them
    private long lastTimestamp = -1L;
    private long sequence = 0L;

    /**
     * Creates a generator for the given node id that reads the given clock.
     *
     * @param nodeId the node id carried in every id, between 0 and 1023 (the 10-bit node field)
     * @param clock the clock whose milliseconds since 2015-01-01T00:00:00Z form the timestamp part of every id
     * @throws IllegalArgumentException with the message {@code NodeId must be between 0 and 1023} when the node id lies
     *         outside that range
     * @throws NullPointerException when the clock is null
     */
    public IdGenerator(int nodeId, Clock clock) {
        if (nodeId < 0 || nodeId > MAX_NODE_ID) {
            throw new IllegalArgumentException(String.format("NodeId must be between %d and %d", 0, MAX_NODE_ID));
        }
        this.nodeId = nodeId;
        this.clock = Objects.requireNonNull(clock, "clock");
    }

    /**
     * Creates a generator for the given node id on the system UTC clock.
     *
     * @param nodeId the node id carried in every id, between 0 and 1023 (the 10-bit node field)
     * @throws IllegalArgumentException with the message {@code NodeId must be between 0 and 1023} when the node id lies
     *         outside that range
     */
    public IdGenerator(int nodeId) {
        this(nodeId, Clock.systemUTC());
    }

    /**
     * Creates a generator on the system UTC clock whose node id is derived from this host: the hash code of the hex
     * strings of all network interfaces' hardware addresses, masked to 10 bits; when the interfaces cannot be read, a
     * {@link SecureRandom} value masked to 10 bits.
     */
    public IdGenerator() {
        this(createNodeId(NetworkInterface::networkInterfaces, new SecureRandom()::nextInt), Clock.systemUTC());
    }

    /**
     * Returns the next id, greater than every id this generator returned before. Thread-safe: calls are serialised on
     * this generator. When 4096 ids have been issued within one millisecond, the call spins until the clock reaches
     * the next millisecond.
     *
     * @return the id, never {@code null}: timestamp, node id and sequence packed into a positive {@code long}
     * @throws IllegalStateException when the clock stepped back by more than {@link #MAX_CLOCK_REGRESSION_MS} ms since
     *         the last call; a smaller step back is bridged by continuing on the last timestamp
     */
    public synchronized Long generate() {
        long currentTimestamp = timestamp();

        if (currentTimestamp < lastTimestamp) {
            long regression = lastTimestamp - currentTimestamp;
            if (regression > MAX_CLOCK_REGRESSION_MS) {
                throw new IllegalStateException(String.format(
                        "Clock moved backwards by %d ms, more than the %d ms the generator bridges",
                        regression, MAX_CLOCK_REGRESSION_MS));
            }
            // Bridge the regression: keep issuing ids on the last timestamp, so they stay unique and increasing.
            currentTimestamp = lastTimestamp;
        }

        if (currentTimestamp == lastTimestamp) {
            sequence = (sequence + 1) & MAX_SEQUENCE;
            if (sequence == 0) {
                // Sequence Exhausted, wait till next millisecond.
                currentTimestamp = waitNextMillis(currentTimestamp);
            }
        } else {
            // reset sequence to start with zero for the next millisecond
            sequence = 0;
        }

        lastTimestamp = currentTimestamp;

        long id = currentTimestamp << (NODE_ID_BITS + SEQUENCE_BITS);
        id |= ((long) nodeId << SEQUENCE_BITS);
        id |= sequence;
        return id;
    }

    // Get current timestamp in milliseconds, adjust for the custom epoch.
    private long timestamp() {
        return clock.millis() - CUSTOM_EPOCH;
    }

    // Block and wait till the clock passes the last timestamp (also after a bridged regression)
    private long waitNextMillis(long currentTimestamp) {
        while (currentTimestamp <= lastTimestamp) {
            Thread.onSpinWait();
            currentTimestamp = timestamp();
        }
        return currentTimestamp;
    }

    /**
     * Derives a node id from the hardware addresses of the given network interfaces.
     *
     * @param interfaces source of the network interfaces whose hardware addresses form the node id
     * @param fallback source of the value used when reading the interfaces throws
     * @return the hash code of the concatenated hex MAC addresses, or the fallback value when reading the interfaces
     *         throws, masked to 10 bits (0..1023)
     */
    static int createNodeId(Callable<Stream<NetworkInterface>> interfaces, IntSupplier fallback) {
        int nodeId;
        try {
            StringBuilder sb = new StringBuilder();
            for (NetworkInterface networkInterface : interfaces.call().toList()) {
                appendHexMac(sb, networkInterface);
            }
            nodeId = sb.toString().hashCode();
        } catch (Exception ex) {
            int fallbackNodeId = fallback.getAsInt() & MAX_NODE_ID;
            log.warn("Node id lookup failed ({}); using fallback node id {}", ex.getMessage(), fallbackNodeId, ex);
            return fallbackNodeId;
        }
        nodeId = nodeId & MAX_NODE_ID;
        return nodeId;
    }

    /**
     * Appends the hardware address of one network interface as upper-case hex, two digits per byte.
     *
     * @param sb the builder that collects the hex addresses
     * @param networkInterface the interface whose hardware address is appended; one without an address adds nothing
     * @throws SocketException when the hardware address cannot be read
     */
    private static void appendHexMac(StringBuilder sb, NetworkInterface networkInterface) throws SocketException {
        byte[] mac = networkInterface.getHardwareAddress();
        if (mac != null) {
            for (byte b : mac) {
                sb.append(String.format("%02X", b));
            }
        }
    }
}
