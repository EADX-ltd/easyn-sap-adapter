package com.eadx.bol.odptokafka.adapter.odp.impl;

import com.eadx.bol.odptokafka.adapter.odp.SapFunctionMissingException;
import com.eadx.bol.odptokafka.common.exception.BolRuntimeException;
import com.sap.conn.jco.JCoException;
import com.sap.conn.jco.JCoFunction;
import com.sap.conn.jco.JCoRepository;
import com.sap.conn.jco.JCoTable;
import lombok.extern.slf4j.Slf4j;

import java.util.List;
import java.util.Optional;
import java.util.stream.Collectors;

import static com.eadx.bol.odptokafka.common.util.Execution.runCatching;

/**
 * Static helpers shared by the JCo calls: looking a function module up, turning a JCo error into the product's
 * {@link BolRuntimeException}, and checking the {@code ET_RETURN} table a call answers with.
 */
@Slf4j
public final class OdpUtils {

    private OdpUtils() {
    }

    /**
     * The product's runtime error for a JCo error: SAP's message, group and key, the JCo error chained as cause.
     *
     * @param e the JCo error
     * @return the runtime error, not thrown
     */
    public static BolRuntimeException sapError(JCoException e) {
        String group = String.valueOf(e.getGroup());
        String key = e.getKey();
        String message = e.getMessage();
        return BolRuntimeException.sapError(message, group, key, e);
    }

    /**
     * The function module {@code name} of the repository, failing with "SAP function module {@code name} not found"
     * and the table when the repository has none (JCo answers {@code null} for an unknown name).
     *
     * @param repository the JCo repository to look the module up in
     * @param name       the function module name
     * @param table      the table (or view) the call is for, named in the failure
     * @return the function module, never {@code null}
     * @throws JCoException                when the repository lookup itself fails
     * @throws SapFunctionMissingException when the repository has no module of that name
     */
    public static JCoFunction requireFunction(JCoRepository repository, String name, String table) throws JCoException {
        JCoFunction function = repository.getFunction(name);
        if (function == null) {
            throw new SapFunctionMissingException("SAP function module " + name + " not found (table " + table + ")");
        }
        return function;
    }

    /**
     * A JCo failure as a {@link BolRuntimeException} whose message starts with the operation that failed (for example
     * {@code "creating view T001"}); does not log, the boundary that handles the exception does.
     *
     * @param context the operation that failed, put in front of SAP's message
     * @param e       the JCo error, chained as cause
     * @return the runtime error, not thrown
     */
    public static BolRuntimeException sapError(String context, JCoException e) {
        return BolRuntimeException.sapError(context + ": " + e.getMessage(), String.valueOf(e.getGroup()), e.getKey(), e);
    }

    /**
     * The check of a call's {@code ET_RETURN}: the first E or A row fails the call with SAP's message, class and
     * number (the message joins every non-blank row); rows with blank TYPE and MESSAGE are ignored; W, I and S rows
     * are logged only.
     *
     * @param etReturn the {@code ET_RETURN} table the call answered with
     * @param function the function module called, named in the message and the log lines
     * @param table    the table (or view) the call is for, named likewise
     * @throws BolRuntimeException when a row has type E or A
     */
    public static void checkReturn(JCoTable etReturn, String function, String table) {
        List<SapReturnRow> rows = SapReturnRow.readAll(etReturn).stream().filter(row -> !row.isBlank()).toList();
        Optional<SapReturnRow> firstFailure = rows.stream().filter(row -> row.messageType().failsCall()).findFirst();
        if (firstFailure.isPresent()) {
            // SAP's group and key of the error: message class and number of the first E/A row
            SapReturnRow failure = firstFailure.get();
            String joined = rows.stream().map(SapReturnRow::describe).collect(Collectors.joining(" | "));
            throw BolRuntimeException.sapError(function + " for " + table + ": " + joined, failure.id(),
                    failure.number(), null);
        }
        for (SapReturnRow row : rows) {
            if (row.messageType() == SapMessageType.WARNING) {
                log.warn("SAP {} message for {}: [{}] {}", function, table, row.type(), row.message());
            } else {
                log.info("SAP {} message for {}: [{}] {}", function, table, row.type(), row.message());
            }
        }
    }

    /**
     * Logs every row of a message table SAP returned to a call whose outcome no longer depends on it (for example the
     * close of an extraction): E and A rows as errors, W rows as warnings, every other row as information; a failure to
     * read the table is logged, not thrown.
     *
     * @param table the message table SAP returned
     */
    public static void logErrors(JCoTable table) {
        runCatching(log, "reading the SAP message table", () -> {
            for (SapReturnRow row : SapReturnRow.readAll(table)) {
                if (row.messageType().failsCall()) {
                    log.error("SAP Error: [{}] {}", row.type(), row.message());
                } else if (row.messageType() == SapMessageType.WARNING) {
                    log.warn("SAP Message: [{}] {}", row.type(), row.message());
                } else {
                    log.info("SAP Message: [{}] {}", row.type(), row.message());
                }
            }
        });
    }
}
