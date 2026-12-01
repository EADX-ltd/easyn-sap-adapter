package com.eadx.bol.odptokafka.adapter.odp;

import java.io.InputStream;

/** Reads the XSD SAP holds for a CDS view. */
public interface OdpViewXsd {
    /**
     * The XSD SAP's {@code ZGET_CDS_XSD} exports for a view; one RFC call.
     *
     * @param viewName the CDS view name
     * @return the XSD bytes, held in memory; never empty
     * @throws com.eadx.bol.odptokafka.common.exception.BolRuntimeException when the RFC call fails, the function module
     *                                                                     is missing or SAP exports no bytes
     */
    InputStream fetchXsd(String viewName);
}
