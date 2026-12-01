package com.eadx.bol.odptokafka.adapter.service.base;

import com.eadx.bol.odptokafka.adapter.odp.OdpConnector;

/**
 * The collaborators an {@link AbstractOdpService} counts a table's records in SAP with; each is null in {@link #NONE},
 * which a service built outside Spring gets.
 *
 * @param odpConnector reaches SAP for the table's record count
 */
public record RecordCountCollaborators(OdpConnector odpConnector) {

    /** No record-count collaborators: the SAP connector is null. */
    public static final RecordCountCollaborators NONE = new RecordCountCollaborators(null);
}
