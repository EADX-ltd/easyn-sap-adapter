package com.eadx.bol.odptokafka.adapter.service.base;

import com.sap.conn.jco.JCoTable;

/**
 * Test-side door to the package-private per-row path of an ODP load, for the per-row measurement: a page's column
 * names, and a row consumer that runs each data row through the same chain as the row handler of
 * {@code AbstractOdpService.loadInternal}: {@link JcoRowDecoder} decode, {@link AbstractOdpService#convertToDto} and
 * {@link KafkaBatchSender}, which sends through the service's producer once a batch is full.
 */
public final class RowPathAccess {

    /** The load id every record of a measured load carries, as a monitored load's records do. */
    private static final Long LOAD_ID = 1L;

    private RowPathAccess() {
    }

    /** The per-row chain of one load: rows go in one at a time, {@link #finish()} sends what is still buffered. */
    public interface RowSink {

        /**
         * Decodes one data row's cells against the page's columns, converts it to the DTO and buffers it for sending.
         * A page is the run of rows passed with the same {@code columns} array: as in {@code OdpExtractor}, the cell
         * field positions are resolved once per page, from its first row.
         */
        void add(JCoTable cells, String[] columns) throws Exception;

        /** Sends the rows still buffered. */
        void finish();
    }

    /** The column names of a page, by position, from its {@code ET_PROJECTION} table. */
    public static String[] columns(JCoTable projection) {
        return JcoRowDecoder.columns(projection);
    }

    /** A fresh row consumer over the service's converter and producer, sending in batches of {@code batchSize} rows. */
    public static RowSink rowSink(AbstractOdpService<?, ?, ?> svc, int batchSize) {
        return typedSink(svc, batchSize);
    }

    private static <K, D, A> RowSink typedSink(AbstractOdpService<K, D, A> svc, int batchSize) {
        final KafkaBatchSender<K, D, A> sender = new KafkaBatchSender<>(svc.producer, batchSize, LOAD_ID);
        return new RowSink() {
            private String[] pageColumns;
            private JcoRowDecoder.CellFields pageFields;

            @Override
            public void add(JCoTable cells, String[] columns) throws Exception {
                if (columns != pageColumns) {
                    pageColumns = columns;
                    pageFields = JcoRowDecoder.CellFields.of(cells);
                }
                JcoRowDecoder.DecodedRow row = JcoRowDecoder.decode(cells, columns, pageFields);
                sender.add(svc.convertToDto(row.values()), row.deleted());
            }

            @Override
            public void finish() {
                sender.finish();
            }
        };
    }
}
