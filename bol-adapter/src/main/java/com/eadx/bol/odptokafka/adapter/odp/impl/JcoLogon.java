package com.eadx.bol.odptokafka.adapter.odp.impl;

import com.sap.conn.jco.ext.DestinationDataProvider;

import java.util.Properties;

/**
 * How the JCo destination logs on to SAP: the host-specific destination properties.
 * The properties common to every logon (client, user, language, system number) are set by the provider.
 */
public sealed interface JcoLogon {

    /** Adds this logon's host properties to the JCo destination properties. */
    void addTo(Properties jcoProperties);

    /** Logon to one application server. */
    record ApplicationServer(String ashost) implements JcoLogon {
        @Override
        public void addTo(Properties jcoProperties) {
            jcoProperties.setProperty(DestinationDataProvider.JCO_ASHOST, ashost);
        }
    }

    /** Logon to a logon group through the message server. */
    record MessageServer(String mshost, String msserv, String group) implements JcoLogon {
        @Override
        public void addTo(Properties jcoProperties) {
            jcoProperties.setProperty(DestinationDataProvider.JCO_MSHOST, mshost);
            jcoProperties.setProperty(DestinationDataProvider.JCO_MSSERV, msserv);
            jcoProperties.setProperty(DestinationDataProvider.JCO_GROUP, group);
        }
    }
}
