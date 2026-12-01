package com.eadx.bol.odptokafka.app.replay;

import com.sap.conn.jco.JCoDestination;
import com.sap.conn.jco.JCoDestinationManager;
import com.sap.conn.jco.JCoException;
import com.sap.conn.jco.ext.DestinationDataEventListener;
import com.sap.conn.jco.ext.DestinationDataProvider;
import com.sap.conn.jco.ext.Environment;

import java.util.Properties;

/**
 * The one JCo destination of the Replay: a {@link DestinationDataProvider} registered once per test JVM. The load needs
 * a real destination object ({@code JCoContext} and {@code execute} take one); nothing ever connects to it: the host is
 * an unreachable TEST-NET address and the replayed functions never reach JCo's transport.
 */
final class ReplayDestination {

    static final String NAME = "BOL_REPLAY";
    private static final JCoDestination DESTINATION;

    static {
        NativeJcoLibrary.check();
        Properties p = new Properties();
        p.setProperty(DestinationDataProvider.JCO_ASHOST, "192.0.2.1");
        p.setProperty(DestinationDataProvider.JCO_SYSNR, "99");
        p.setProperty(DestinationDataProvider.JCO_CLIENT, "000");
        p.setProperty(DestinationDataProvider.JCO_USER, "replay");
        p.setProperty(DestinationDataProvider.JCO_PASSWD, "replay");
        p.setProperty(DestinationDataProvider.JCO_LANG, "EN");
        if (!Environment.isDestinationDataProviderRegistered()) {
            Environment.registerDestinationDataProvider(new DestinationDataProvider() {
                @Override
                public Properties getDestinationProperties(String name) {
                    return NAME.equals(name) ? p : null;
                }

                @Override
                public boolean supportsEvents() {
                    return false;
                }

                @Override
                public void setDestinationDataEventListener(DestinationDataEventListener listener) {
                    // no events: the properties never change
                }
            });
        }
        try {
            DESTINATION = JCoDestinationManager.getDestination(NAME);
        } catch (JCoException e) {
            throw new IllegalStateException("destination " + NAME + " not available: another DestinationDataProvider "
                    + "was registered in this JVM before the Replay", e);
        }
    }

    private ReplayDestination() {
    }

    static JCoDestination destination() {
        return DESTINATION;
    }
}
