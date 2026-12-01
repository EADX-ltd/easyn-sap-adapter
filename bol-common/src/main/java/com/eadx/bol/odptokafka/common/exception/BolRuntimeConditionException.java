package com.eadx.bol.odptokafka.common.exception;

import java.io.Serial;
import lombok.AccessLevel;
import lombok.experimental.Accessors;
import lombok.experimental.FieldDefaults;

/**
 * A call refused because a failure condition is set (for instance the SAP connection is known to be down), thrown by
 * the {@code @BolRetry} condition check before the method runs. The REST layer answers it with HTTP 503 and the
 * exception's message. It is a {@link BolRuntimeException}: a {@code catch (BolRuntimeException e)} catches it too, and
 * the REST layer's handler for this class wins over the general 500 one because it is the more specific.
 */
@FieldDefaults(level = AccessLevel.PRIVATE)
@Accessors(chain = true)
public class BolRuntimeConditionException extends BolRuntimeException {

    @Serial
    private static final long serialVersionUID = 1L;

    private BolRuntimeConditionException(String message) {
        super(message);
    }

    /**
     * A refusal with the given text and cause.
     *
     * @param message the text returned by {@link #getMessage()} and sent as the 503 answer's detail
     * @param cause   the failure that set the condition, or {@code null} when there is none
     */
    public BolRuntimeConditionException(String message, Throwable cause) {
        super(message, cause);
    }

    /**
     * A refusal with only a text, no cause.
     *
     * @param message the text returned by {@link #getMessage()} and sent as the 503 answer's detail
     * @return a new exception, not thrown
     */
    public static BolRuntimeConditionException withMessage(String message) {
        return new BolRuntimeConditionException(message);
    }

    /**
     * Wraps a failure as a refusal that keeps it as cause and copies its message.
     *
     * @param exception the failure to wrap; must not be {@code null}
     * @return a new exception, not thrown, whose message is the wrapped one's ({@code null} when that has none)
     * @throws NullPointerException when {@code exception} is {@code null}
     */
    public static BolRuntimeConditionException wrap(Exception exception) {
        return new BolRuntimeConditionException(exception.getMessage(), exception);
    }

}
