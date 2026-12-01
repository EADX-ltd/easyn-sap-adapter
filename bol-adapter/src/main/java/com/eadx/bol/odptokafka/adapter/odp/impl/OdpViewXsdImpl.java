package com.eadx.bol.odptokafka.adapter.odp.impl;

import com.eadx.bol.odptokafka.common.exception.BolRuntimeException;
import com.eadx.bol.odptokafka.adapter.odp.OdpDataProvider;
import com.eadx.bol.odptokafka.adapter.odp.OdpViewXsd;
import com.sap.conn.jco.JCoDestination;
import com.sap.conn.jco.JCoException;
import com.sap.conn.jco.JCoFunction;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Component;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;

/**
 * {@link OdpViewXsd} over JCo: calls {@code ZGET_CDS_XSD} on the open destination and reads its {@code RV_XML} export
 * fully into memory. Active when {@code odp.services.enabled} is {@code true}.
 */
@Component
@org.springframework.boot.autoconfigure.condition.ConditionalOnProperty(name = "odp.services.enabled", havingValue = "true")
@RequiredArgsConstructor
public class OdpViewXsdImpl implements OdpViewXsd {

    private static final String XSD_FUNCTION = "ZGET_CDS_XSD";

    private final OdpDataProvider odpDataProvider;

    /**
     * {@inheritDoc}
     * <p>
     * Fails naming the view when SAP has no {@code ZGET_CDS_XSD} or its {@code RV_XML} export holds no bytes (JCo
     * answers an empty stream, not {@code null}, for an export field without a value).
     */
    @Override
    public InputStream fetchXsd(String viewName) {
        try {
            JCoDestination destination = odpDataProvider.getDestination();
            JCoFunction func = OdpUtils.requireFunction(destination.getRepository(), XSD_FUNCTION, viewName);
            func.getImportParameterList().setValue("IV_VIEW", viewName);
            func.execute(destination);
            byte[] xsd = func.getExportParameterList().getBinaryStream("RV_XML").readAllBytes();
            if (xsd.length == 0) {
                throw BolRuntimeException.withMessage(
                        "SAP function module " + XSD_FUNCTION + " returned no RV_XML for view " + viewName);
            }
            return new ByteArrayInputStream(xsd);
        } catch (JCoException e) {
            throw OdpUtils.sapError(e);
        } catch (IOException e) {
            throw new UncheckedIOException("reading RV_XML of view " + viewName, e);
        }
    }

}
