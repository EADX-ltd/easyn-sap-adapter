package com.eadx.bol.odptokafka.adapter.service.base;

import com.eadx.bol.odptokafka.adapter.table.TableDefinition;
import com.eadx.bol.odptokafka.adapter.odp.JcoData;
import com.eadx.bol.odptokafka.adapter.odp.OdpDataProvider;
import com.eadx.bol.odptokafka.adapter.odp.impl.OdpUtils;
import com.fasterxml.jackson.databind.JsonMappingException;
import com.sap.conn.jco.JCoContext;
import com.sap.conn.jco.JCoDestination;
import com.sap.conn.jco.JCoException;
import com.sap.conn.jco.JCoFunction;
import com.sap.conn.jco.JCoParameterList;
import com.sap.conn.jco.JCoTable;
import org.apache.commons.lang3.StringUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.List;
import java.util.Optional;
import java.util.function.LongSupplier;

/**
 * The SAP ODP extraction of one table: resets the delta subscription, opens an extraction pointer, fetches its pages
 * and closes it, through the {@code RODPS_REPL_ODP_*} function modules. Every opened pointer is listed in the shared
 * pointer list until it is closed. Holds no other state, so a new instance per call is cheap.
 */
final class OdpExtractor {

    private static final Logger LOG = LoggerFactory.getLogger(OdpExtractor.class);

    private static final String RESET = "RODPS_REPL_ODP_RESET";
    private static final String OPEN = "RODPS_REPL_ODP_OPEN";
    private static final String FETCH = "RODPS_REPL_ODP_FETCH_COLUMN";
    private static final String CLOSE = "RODPS_REPL_ODP_CLOSE";
    private static final String ET_RETURN = "ET_RETURN";
    private static final String I_POINTER = "I_POINTER";
    private static final String SUBSCRIBER_TYPE = "I_SUBSCRIBER_TYPE";
    private static final String SUBSCRIBER_NAME = "I_SUBSCRIBER_NAME";
    private static final String SUBSCRIBER_PROCESS = "I_SUBSCRIBER_PROCESS";
    private static final String CONTEXT = "I_CONTEXT";
    private static final String ODPNAME = "I_ODPNAME";
    private static final String SUBSCRIBER_TYPE_LOCAL_SYSTEM = "LOCAL_SYSTEM";
    private static final String CONTEXT_ABAP_CDS = "ABAP_CDS";

    /** Receives each decoded row of a page loop. */
    @FunctionalInterface
    interface RowHandler {

        /**
         * Handles one decoded row.
         *
         * @throws JsonMappingException when the row cannot be mapped to the table's DTO
         */
        void accept(JcoRowDecoder.DecodedRow row) throws JsonMappingException;
    }

    private final OdpDataProvider odpDataProvider;
    private final TableDefinition viewClassType;
    private final String tableName;
    private final List<String> openedConnections;

    /**
     * @param odpDataProvider   the JCo destination and repository
     * @param viewClassType     the table: its view name and the subscriber names derived from its table name
     * @param tableName         the table name used in error messages
     * @param openedConnections the shared list of opened pointers, added to on open and removed from on close
     */
    OdpExtractor(OdpDataProvider odpDataProvider, TableDefinition viewClassType, String tableName,
                 List<String> openedConnections) {
        this.odpDataProvider = odpDataProvider;
        this.viewClassType = viewClassType;
        this.tableName = tableName;
        this.openedConnections = openedConnections;
    }

    /**
     * One extraction run inside a JCo context: opens a pointer, runs the page loop over it and, after the last page,
     * returns what {@code afterLastPage} returns. The pointer is closed and the JCo context ended on every outcome,
     * before any exception leaves this method; a failure to end the context is logged, never thrown.
     *
     * @param extractionMode   the SAP extraction mode ({@code F} full, {@code D} delta)
     * @param packageSizeBytes the maximum package size in bytes (SAP's {@code I_MAXPACKAGESIZE}), parsed at start-up
     * @param rows             receives each decoded row
     * @param afterLastPage    runs once after the last page; its result is the result of the run
     * @return the result of {@code afterLastPage}
     * @throws JCoException         when the JCo context cannot begin
     * @throws JsonMappingException when the row handler throws it
     */
    long extract(String extractionMode, int packageSizeBytes, RowHandler rows, LongSupplier afterLastPage)
            throws JCoException, JsonMappingException {
        String pointer = null;
        JCoDestination destination = null;
        try {
            destination = odpDataProvider.getDestination();
            JCoContext.begin(destination);
            pointer = open(extractionMode, packageSizeBytes);
            forEachRow(pointer, rows);
            return afterLastPage.getAsLong();
        } finally {
            close(pointer);
            if (destination != null) {
                try {
                    JCoContext.end(destination);
                } catch (JCoException e) {
                    LOG.error("Failed to end JCo context", e);
                }
            }
        }
    }

    /** Resets the table's delta subscription; an SAP error or an error in {@code ET_RETURN} is thrown. */
    void reset() {
        JCoFunction odpReset = function(RESET);
        subscribe(odpReset.getImportParameterList());
        execute(odpReset, "RESET");
    }

    /**
     * Opens an extraction pointer and lists it as opened.
     *
     * @param extractionMode   the SAP extraction mode ({@code F} full, {@code D} delta)
     * @param packageSizeBytes the maximum package size in bytes, SAP's {@code I_MAXPACKAGESIZE}
     * @return the pointer SAP returned
     */
    String open(String extractionMode, int packageSizeBytes) {
        JCoFunction odpOpen = function(OPEN);
        JCoParameterList imports = odpOpen.getImportParameterList();
        subscribe(imports);
        imports.setValue("I_EXTRACTION_MODE", extractionMode);
        imports.setValue("I_MAXPACKAGESIZE", packageSizeBytes);
        execute(odpOpen, "OPEN");

        String pointer = odpOpen.getExportParameterList().getString("E_POINTER");
        openedConnections.add(pointer);
        return pointer;
    }

    /**
     * Closes a pointer and removes it from the opened list; a blank pointer is skipped. A failure is logged, never
     * thrown: closing runs in {@code finally} blocks.
     */
    void close(String pointer) {
        if (StringUtils.isBlank(pointer)) {
            LOG.warn("Connection is not opened. Skipping close ...");
            return;
        }
        JCoFunction odpClose = function(CLOSE);
        try {
            odpClose.getImportParameterList().setValue(I_POINTER, pointer);
            odpClose.execute(odpDataProvider.getDestination());
            OdpUtils.logErrors(odpClose.getTableParameterList().getTable(ET_RETURN));
        } catch (JCoException e) {
            LOG.error("Error while closing connection {}", pointer, e);
        } finally {
            openedConnections.remove(pointer);
        }
    }

    /** Closes every pointer still listed as opened. */
    void closeAll() {
        openedConnections.forEach(this::close);
    }

    /**
     * The page loop: fetches pages of the pointer until SAP reports no more data, hands each decoded row to the
     * handler and frees the page's native buffers after its last row.
     *
     * @throws JsonMappingException when the handler throws it; the loop stops there
     */
    void forEachRow(String pointer, RowHandler handler) throws JsonMappingException {
        for (Optional<JcoData> page = fetch(pointer); page.isPresent(); page = fetch(pointer)) {
            forEachRowOfPage(page.get(), handler);
            clearJcoTables(page.get());
        }
    }

    private static void forEachRowOfPage(JcoData page, RowHandler handler) throws JsonMappingException {
        final JCoTable data = page.getData();
        final String[] columns = JcoRowDecoder.columns(page.getIndex());
        final int n = data.getNumRows();
        if (n == 0) {
            return;
        }
        data.firstRow();
        final JcoRowDecoder.CellFields fields = JcoRowDecoder.CellFields.of(data.getTable(0));
        for (int r = 0; r < n; r++, data.nextRow()) {
            handler.accept(JcoRowDecoder.decode(data.getTable(0), columns, fields));
        }
    }

    /** One page of the pointer, or {@link Optional#empty()} when SAP reports no more data or returns no data set. */
    private Optional<JcoData> fetch(String pointer) {
        JCoFunction odpFetch = function(FETCH);
        odpFetch.getImportParameterList().setValue(I_POINTER, pointer);
        execute(odpFetch, "FETCH");

        if ("X".equals(odpFetch.getExportParameterList().getString("E_NO_MORE_DATA"))) {
            return Optional.empty();
        }
        JCoTable data = odpFetch.getExportParameterList().getTable("ET_DATA_SET");
        if (data == null) {
            return Optional.empty();
        }
        return Optional.of(new JcoData()
                .setData(data)
                .setIndex(odpFetch.getTableParameterList().getTable("ET_PROJECTION")));
    }

    private void subscribe(JCoParameterList imports) {
        imports.setValue(SUBSCRIBER_TYPE, SUBSCRIBER_TYPE_LOCAL_SYSTEM);
        imports.setValue(SUBSCRIBER_NAME, viewClassType.getTableName() + "_NAME");
        imports.setValue(SUBSCRIBER_PROCESS, viewClassType.getTableName() + "_PROCESS");
        imports.setValue(CONTEXT, CONTEXT_ABAP_CDS);
        imports.setValue(ODPNAME, viewClassType.getViewName());
    }

    private void execute(JCoFunction function, String step) {
        try {
            function.execute(odpDataProvider.getDestination());
            OdpUtils.checkReturn(function.getTableParameterList().getTable(ET_RETURN), step, tableName);
        } catch (JCoException e) {
            throw OdpUtils.sapError(e);
        }
    }

    private JCoFunction function(String name) {
        try {
            return OdpUtils.requireFunction(odpDataProvider.getJCoRepository(), name, tableName);
        } catch (JCoException e) {
            throw OdpUtils.sapError(e);
        }
    }

    /** Frees the page's native buffers at once to keep the heap steady; a failed clear is logged, never thrown. */
    private static void clearJcoTables(JcoData page) {
        try {
            JCoTable data = page.getData();
            JCoTable index = page.getIndex();
            if (data != null) {
                data.clear();
            }
            if (index != null) {
                index.clear();
            }
            page.setData(null).setIndex(null);
        } catch (RuntimeException e) {
            // Best-effort cleanup boundary: a failed clear (JCoRuntimeException) must not fail the page.
            LOG.debug("JCo clear failed (ignored)", e);
        }
    }
}
