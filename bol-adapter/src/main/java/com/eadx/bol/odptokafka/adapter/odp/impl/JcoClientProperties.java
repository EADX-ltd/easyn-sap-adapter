package com.eadx.bol.odptokafka.adapter.odp.impl;

import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * The JCo logon settings of {@link OdpDataProviderImpl} and {@link JcoLogonConfiguration}, under the prefix
 * {@code jco.client}. The SNC and pool settings under the same prefix are not bound here: the provider reads them
 * through its optional settings. {@link #toString()} prints {@code ***} in place of the password.
 *
 * @param client  the SAP client
 * @param user    the SAP user
 * @param passwd  the SAP password
 * @param lang    the logon language
 * @param sysnr   the system number
 * @param r3name  the system name; left out of the destination when blank
 * @param ashost  the application server of the application-server logon
 * @param mshost  the message server of the message-server logon (profile {@code ms})
 * @param msserv  the message-server service (profile {@code ms})
 * @param group   the logon group of the message-server logon (profile {@code ms})
 */
@ConfigurationProperties("jco.client")
public record JcoClientProperties(String client, String user, String passwd, String lang, String sysnr,
                                  String r3name, String ashost, String mshost, String msserv, String group) {

    /**
     * Shows the settings and hides the password.
     *
     * @return the components, the password as {@code ***}
     */
    @Override
    public String toString() {
        return "JcoClientProperties[client=" + client + ", user=" + user + ", passwd=***, lang=" + lang
                + ", sysnr=" + sysnr + ", r3name=" + r3name + ", ashost=" + ashost + ", mshost=" + mshost
                + ", msserv=" + msserv + ", group=" + group + "]";
    }
}
