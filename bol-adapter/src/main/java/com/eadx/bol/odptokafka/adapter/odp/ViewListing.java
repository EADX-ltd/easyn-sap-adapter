package com.eadx.bol.odptokafka.adapter.odp;

import com.eadx.bol.odptokafka.adapter.dto.odp.sap.ViewDescription;

import java.util.List;

/**
 * The outcome of listing the views of every table: the views of the tables that answered and one failure per table
 * that did not, both in the order of the table catalog.
 *
 * @param views          the views of the tables whose call succeeded; a table SAP knows no view for adds none
 * @param failures       one entry per table whose call failed
 * @param answeredTables the number of tables whose call succeeded, with or without views
 */
public record ViewListing(List<ViewDescription> views, List<TableViewFailure> failures, int answeredTables) {

    /**
     * Copies both lists so the listing cannot change after it is built.
     *
     * @param views          the views of the tables that answered
     * @param failures       the failures of the tables that did not
     * @param answeredTables the number of tables that answered
     */
    public ViewListing {
        views = List.copyOf(views);
        failures = List.copyOf(failures);
    }

    /**
     * Whether no table answered and at least one failed; an empty table list is not a failure.
     *
     * @return {@code true} when every table's call failed
     */
    public boolean everyTableFailed() {
        return answeredTables == 0 && !failures.isEmpty();
    }
}
