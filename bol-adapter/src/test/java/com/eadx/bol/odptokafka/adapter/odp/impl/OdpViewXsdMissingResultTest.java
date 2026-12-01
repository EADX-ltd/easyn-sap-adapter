package com.eadx.bol.odptokafka.adapter.odp.impl;

import com.eadx.bol.odptokafka.adapter.odp.OdpDataProvider;
import com.sap.conn.jco.JCoDestination;
import com.sap.conn.jco.JCoFunction;
import com.sap.conn.jco.JCoParameterList;
import com.sap.conn.jco.JCoRepository;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayInputStream;

import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * The XSD dump of a view fails naming the view when SAP has no {@code ZGET_CDS_XSD} function module or when its
 * {@code RV_XML} export holds no bytes; SAP is Mockito doubles of the JCo destination, repository and function.
 */
class OdpViewXsdMissingResultTest {

    private static final String VIEW = "C_SALESORGANIZATIONDEX";
    private static final String MODULE = "ZGET_CDS_XSD";

    @Test
    @DisplayName("an empty RV_XML export fails the XSD dump naming RV_XML and the view")
    void emptyXsdStreamFailsNamingTheView() throws Exception {
        JCoRepository repository = mock(JCoRepository.class);
        JCoFunction function = mock(JCoFunction.class);
        JCoParameterList imports = mock(JCoParameterList.class);
        JCoParameterList exports = mock(JCoParameterList.class);
        when(repository.getFunction(MODULE)).thenReturn(function);
        when(function.getImportParameterList()).thenReturn(imports);
        when(function.getExportParameterList()).thenReturn(exports);
        when(exports.getBinaryStream("RV_XML")).thenReturn(new ByteArrayInputStream(new byte[0]));

        RuntimeException thrown = assertThrows(RuntimeException.class,
                () -> new OdpViewXsdImpl(provider(repository)).fetchXsd(VIEW));

        String message = String.valueOf(thrown.getMessage());
        assertTrue(message.contains("RV_XML"), "view " + VIEW + ": the failure does not name RV_XML: " + message);
        assertTrue(message.contains(VIEW), "view " + VIEW + ": the failure does not name the view: " + message);
    }

    @Test
    @DisplayName("a repository without ZGET_CDS_XSD fails the XSD dump naming the module and the view")
    void missingXsdModuleFailsNamingModuleAndView() throws Exception {
        JCoRepository repository = mock(JCoRepository.class);

        RuntimeException thrown = assertThrows(RuntimeException.class,
                () -> new OdpViewXsdImpl(provider(repository)).fetchXsd(VIEW));

        String message = String.valueOf(thrown.getMessage());
        assertTrue(message.contains(MODULE), "view " + VIEW + ": the failure does not name " + MODULE + ": " + message);
        assertTrue(message.contains(VIEW), "view " + VIEW + ": the failure does not name the view: " + message);
    }

    private static OdpDataProvider provider(JCoRepository repository) throws Exception {
        JCoDestination destination = mock(JCoDestination.class);
        when(destination.getRepository()).thenReturn(repository);
        OdpDataProvider provider = mock(OdpDataProvider.class);
        when(provider.getDestination()).thenReturn(destination);
        when(provider.getJCoRepository()).thenReturn(repository);
        return provider;
    }
}
