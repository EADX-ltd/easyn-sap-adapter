package com.eadx.bol.odptokafka.adapter.service.base;

import com.eadx.bol.odptokafka.adapter.odp.OdpDataProvider;
import com.eadx.bol.odptokafka.adapter.odp.impl.OdpConnectorImpl;
import com.eadx.bol.odptokafka.adapter.table.TestTableCatalogs;
import com.eadx.bol.odptokafka.common.exception.BolUpstreamErrorException;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.sap.conn.jco.JCoDestination;
import com.sap.conn.jco.JCoException;
import com.sap.conn.jco.JCoFunction;
import com.sap.conn.jco.JCoParameterList;
import com.sap.conn.jco.JCoRepository;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * A SAP error answering the record count's {@code ZGET_TABLE_RECORDS} call leaves the connector, the record count
 * and the filtered count as a {@link BolUpstreamErrorException} with SAP's group and key, the exception the REST layer
 * answers 502; SAP is Mockito doubles of the JCo destination, repository and function.
 */
class SapRecordCountSapErrorTest {

    private static final String TABLE = "T023T";
    private static final String EXPECTED_GROUP = String.valueOf(JCoException.JCO_ERROR_SYSTEM_FAILURE);
    private static final String EXPECTED_KEY = "RFC_ERROR_SYSTEM_FAILURE";

    private OdpConnectorImpl connector;

    /** A row of the counted table whose one {@code @JsonProperty} field the filtered count validates against. */
    public static class CountedRow {
        @JsonProperty("MATKL")
        public String matkl;
    }

    @BeforeEach
    void connectorWhoseCountFails() throws Exception {
        JCoDestination destination = mock(JCoDestination.class);
        JCoRepository repository = mock(JCoRepository.class);
        JCoFunction function = mock(JCoFunction.class);
        JCoParameterList imports = mock(JCoParameterList.class);
        when(repository.getFunction("ZGET_TABLE_RECORDS")).thenReturn(function);
        when(function.getImportParameterList()).thenReturn(imports);
        JCoException jco = new JCoException(JCoException.JCO_ERROR_SYSTEM_FAILURE, "RFC_ERROR_SYSTEM_FAILURE",
                "system failure stated by the test");
        doThrow(jco).when(function).execute(destination);

        OdpDataProvider provider = mock(OdpDataProvider.class);
        when(provider.getDestination()).thenReturn(destination);
        when(provider.getJCoRepository()).thenReturn(repository);
        connector = new OdpConnectorImpl(provider, TestTableCatalogs.lazily(TestTableCatalogs.ofDefinitions(List.of())));
    }

    @Test
    @DisplayName("a JCo error of ZGET_TABLE_RECORDS leaves getRecords as a BolUpstreamErrorException with SAP's group and key")
    void getRecordsThrowsUpstreamErrorWithGroupAndKey() {
        BolUpstreamErrorException thrown = assertThrows(BolUpstreamErrorException.class,
                () -> connector.getRecords(TABLE, null), "record count of " + TABLE);

        assertEquals(EXPECTED_GROUP, thrown.getGroup(), "group of the SAP error");
        assertEquals(EXPECTED_KEY, thrown.getKey(), "key of the SAP error");
    }

    @Test
    @DisplayName("a JCo error during countAll reaches the caller as a BolUpstreamErrorException, not a plain BolRuntimeException")
    void countAllThrowsUpstreamErrorWithGroupAndKey() {
        SapRecordCount recordCount = new SapRecordCount(connector, TABLE, Object.class);

        BolUpstreamErrorException thrown = assertThrows(BolUpstreamErrorException.class, recordCount::countAll,
                "record count of " + TABLE);

        assertEquals(EXPECTED_GROUP, thrown.getGroup(), "group of the SAP error");
        assertEquals(EXPECTED_KEY, thrown.getKey(), "key of the SAP error");
    }

    @Test
    @DisplayName("a JCo error during the filtered count reaches the caller as a BolUpstreamErrorException with SAP's group and key")
    void filteredCountThrowsUpstreamErrorWithGroupAndKey() {
        SapRecordCount recordCount = new SapRecordCount(connector, TABLE, CountedRow.class);

        BolUpstreamErrorException thrown = assertThrows(BolUpstreamErrorException.class,
                () -> recordCount.count("MATKL", "EQ", "X"), "filtered record count of " + TABLE + " on MATKL");

        assertEquals(EXPECTED_GROUP, thrown.getGroup(), "group of the SAP error");
        assertEquals(EXPECTED_KEY, thrown.getKey(), "key of the SAP error");
    }
}
