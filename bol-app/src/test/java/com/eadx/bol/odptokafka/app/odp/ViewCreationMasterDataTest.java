package com.eadx.bol.odptokafka.app.odp;

import com.eadx.bol.odptokafka.adapter.enums.SourceSystem;
import com.eadx.bol.odptokafka.adapter.odp.OdpConnector;
import com.eadx.bol.odptokafka.adapter.odp.OdpDataProvider;
import com.eadx.bol.odptokafka.adapter.odp.TableType;
import com.eadx.bol.odptokafka.adapter.odp.impl.OdpConnectorImpl;
import com.eadx.bol.odptokafka.adapter.table.TableDefinition;
import com.eadx.bol.odptokafka.adapter.table.TestTableCatalogs;
import com.sap.conn.jco.JCoDestination;
import com.sap.conn.jco.JCoFunction;
import com.sap.conn.jco.JCoParameterList;
import com.sap.conn.jco.JCoRepository;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.anyChar;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * View creation without a table type: the connector takes the table type from the definition the catalog holds for
 * the table, and a table the catalog does not hold is transactional. Only the SAP boundary is mocked; the creating
 * call is stopped before it is sent.
 */
class ViewCreationMasterDataTest {

    private static final String MASTER_TABLE = "AUFK";
    private static final String TRANSACTIONAL_TABLE = "ACDOCA";
    private static final String UNKNOWN_TABLE = "ZNOTINCATALOG";

    private final OdpDataProvider odpDataProvider = mock(OdpDataProvider.class);

    private OdpConnector connector;

    private JCoParameterList params;

    @BeforeEach
    void stopBeforeExecute() throws Exception {
        JCoDestination destination = mock(JCoDestination.class);
        JCoRepository repository = mock(JCoRepository.class);
        JCoFunction function = mock(JCoFunction.class);
        params = mock(JCoParameterList.class);
        when(odpDataProvider.getDestination()).thenReturn(destination);
        when(destination.getRepository()).thenReturn(repository);
        when(repository.getFunction("ZCREATE_CDS")).thenReturn(function);
        when(function.getImportParameterList()).thenReturn(params);
        doThrow(new IllegalStateException("stop before execute")).when(function).execute(destination);
        connector = new OdpConnectorImpl(odpDataProvider, TestTableCatalogs.lazily(TestTableCatalogs.ofDefinitions(List.of(
                new TestDefinition(MASTER_TABLE, TableType.MASTER_DATA),
                new TestDefinition(TRANSACTIONAL_TABLE, TableType.TRANSACTIONAL)))));
    }

    @Test
    @DisplayName("L3-14 view creation for a master-data table sets the master flag")
    void masterDataTableSetsMasterFlag() {
        assertThrows(IllegalStateException.class, () -> connector.createView(MASTER_TABLE));

        verify(params).setValue("IV_TABLE_NAME", MASTER_TABLE);
        verify(params).setValue("IV_MASTER", 'X');
    }

    @Test
    @DisplayName("L3-14 view creation for a transactional table leaves the master flag unset")
    void transactionalTableLeavesMasterFlagUnset() {
        assertThrows(IllegalStateException.class, () -> connector.createView(TRANSACTIONAL_TABLE));

        verify(params).setValue("IV_TABLE_NAME", TRANSACTIONAL_TABLE);
        verify(params, never()).setValue(eq("IV_MASTER"), anyChar());
    }

    @Test
    @DisplayName("view creation of a table the catalog does not hold is transactional")
    void tableOutsideTheCatalogIsTransactional() {
        assertThrows(IllegalStateException.class, () -> connector.createView(UNKNOWN_TABLE));

        verify(params).setValue("IV_TABLE_NAME", UNKNOWN_TABLE);
        verify(params, never()).setValue(eq("IV_MASTER"), anyChar());
    }

    /** A test-only S/4 table definition: the table name and table type as given, {@link Object} for both classes. */
    private record TestDefinition(String tableName, TableType tableType) implements TableDefinition {

        @Override
        public String getTableName() {
            return tableName;
        }

        @Override
        public String getTopicName() {
            return "topic-" + tableName;
        }

        @Override
        public String getViewName() {
            return "ZV" + tableName;
        }

        @Override
        public Class<?> getClassType() {
            return Object.class;
        }

        @Override
        public Class<?> getAvroClassType() {
            return Object.class;
        }

        @Override
        public SourceSystem getSourceSystem() {
            return SourceSystem.S4;
        }

        @Override
        public TableType getTableType() {
            return tableType;
        }
    }
}
