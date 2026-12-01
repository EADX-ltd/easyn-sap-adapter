package com.eadx.bol.odptokafka.common.exception;

import java.io.Serial;
import lombok.AccessLevel;
import lombok.Getter;
import lombok.experimental.Accessors;
import lombok.experimental.FieldDefaults;

/**
 * The unchecked failure of BOL's own code. The REST layer answers it with HTTP 500 and a fixed text, unless a subclass
 * has a status of its own ({@link BolValidationException} 400, {@link BolUpstreamErrorException} 502,
 * {@link BolUpstreamUnavailableException} 503, {@link BolRuntimeConditionException} 503). {@code getGroup()} and
 * {@code getKey()} are set only for an error SAP reported.
 */
@FieldDefaults(level = AccessLevel.PRIVATE)
@Accessors(chain = true)
public class BolRuntimeException extends RuntimeException {

    @Serial
    private static final long serialVersionUID = 1L;

    /** SAP's error group; {@code null} unless built by {@link #sapError}. */
    @Getter
    String group;

    /** SAP's error key; {@code null} unless built by {@link #sapError}. */
    @Getter
    String key;

    /**
     * A failure with only a text: no cause is set, so {@link #getCause()} answers {@code null} and
     * {@link #initCause(Throwable)} may still set one; group and key stay {@code null}.
     *
     * @param message the text returned by {@link #getMessage()}, unchanged
     */
    protected BolRuntimeException(String message) {
        super(message);
    }

    /**
     * A failure with the given text and cause; group and key stay {@code null}.
     *
     * @param message the text returned by {@link #getMessage()}, unchanged
     * @param cause   the failure this one reports, or {@code null} when there is none
     */
    public BolRuntimeException(String message, Throwable cause) {
        super(message, cause);
    }

    /**
     * An error SAP reported. The message becomes {@code SAP error group <group> key <key>: <message>}; group and key are
     * also kept for {@code getGroup()} and {@code getKey()}.
     *
     * @param message SAP's error text
     * @param group   SAP's error group
     * @param key     SAP's error key
     * @param cause   the exception the SAP call threw, or {@code null}
     */
    protected BolRuntimeException(String message, String group, String key, Throwable cause) {
        super("SAP error group " + group + " key " + key + ": " + message, cause);
        this.group = group;
        this.key = key;
    }

    /** An error SAP reported, as a {@link BolUpstreamErrorException}: keeps SAP's message, group and key and chains the cause. */
    public static BolRuntimeException sapError(String message, String group, String key, Throwable cause) {
        return new BolUpstreamErrorException(message, group, key, cause);
    }

    /**
     * A failure with only a text: no cause, group or key.
     *
     * @param message the text returned by {@link #getMessage()}, unchanged
     * @return a new exception, not thrown
     */
    public static BolRuntimeException withMessage(String message) {
        return new BolRuntimeException(message);
    }

    /**
     * Wraps a failure as an unchecked BOL failure that keeps it as cause and copies its message.
     *
     * @param exception the failure to wrap; must not be {@code null}
     * @return a new exception, not thrown, whose message is the wrapped one's ({@code null} when that has none)
     * @throws NullPointerException when {@code exception} is {@code null}
     */
    public static BolRuntimeException wrap(Throwable exception) {
        return new BolRuntimeException(exception.getMessage(), exception);
    }

}
