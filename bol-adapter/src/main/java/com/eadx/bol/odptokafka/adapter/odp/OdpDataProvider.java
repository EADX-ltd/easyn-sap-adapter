package com.eadx.bol.odptokafka.adapter.odp;

import com.sap.conn.jco.JCoDestination;
import com.sap.conn.jco.JCoRepository;
import com.sap.conn.jco.ext.DestinationDataProvider;

/**
 * The one SAP connection of the process: as a JCo {@link DestinationDataProvider} it supplies the logon settings, and
 * it hands the opened destination and repository to every SAP call. The connection opens once, in the background
 * ({@link OdpCoordinator}); the getters wait for it.
 */
public interface OdpDataProvider extends DestinationDataProvider {
    /**
     * The opened SAP destination, after waiting for {@link #initConnection()} to finish for at most
     * {@code odp.connection.wait.ms} milliseconds.
     *
     * @return the destination, never {@code null}
     * @throws com.eadx.bol.odptokafka.common.exception.BolRuntimeException when the connection is not open within the
     *                                                                     wait or the waiting thread is interrupted
     */
    JCoDestination getDestination();

    /**
     * The function module repository of the opened destination, after the same wait as {@link #getDestination()}.
     *
     * @return the repository, never {@code null}
     * @throws com.eadx.bol.odptokafka.common.exception.BolRuntimeException when the connection is not open within the
     *                                                                     wait or the waiting thread is interrupted
     */
    JCoRepository getJCoRepository();

    /**
     * Opens the SAP connection: registers this provider with JCo unless a provider is registered already, opens the
     * destination and its repository and releases every caller waiting in the getters. Once the provider has shut
     * down, registers nothing and returns without opening a connection.
     *
     * @throws com.eadx.bol.odptokafka.common.exception.BolRuntimeException wrapping the JCo error when the destination
     *                                                                     does not open
     */
    void initConnection();

}
