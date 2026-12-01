package com.eadx.bol.odptokafka.adapter.sample;

import com.eadx.bol.odptokafka.adapter.enums.SourceSystem;
import com.eadx.bol.odptokafka.adapter.odp.TableType;
import com.eadx.bol.odptokafka.adapter.table.TableDefinition;
import com.eadx.bol.odptokafka.common.kafka.TableTopicName;

/**
 * Extension point "table definition" of the sample table: the definition of the S/4 CDS view
 * {@code C_SalesOrganizationDEX}, switched on by
 * {@code bol.sample.enabled=true} through {@link SampleTableConfiguration}.
 * <p>
 * Its fields and key are inferred from public SAP documentation (SAP Help, CDS Views for Sales,
 * {@code https://help.sap.com/docs/SAP_S4HANA_ON-PREMISE/ee6ff9b281d8448f96b4fe6c89f2bdc8/87fae757dc3bf032e10000000a441470.html})
 * and not verified against a system: key {@code SALESORGANIZATION}, then {@code SALESORGANIZATIONCURRENCY},
 * {@code COMPANYCODE} and {@code INTERCOMPANYBILLINGCUSTOMER}.
 */
public enum SampleTable implements TableDefinition {

    /** The CDS view {@code C_SalesOrganizationDEX}, master data read over ODP. */
    C_SALESORGANIZATIONDEX;

    private static final String VIEW = "C_SALESORGANIZATIONDEX";

    @Override
    public String getTableName() {
        return VIEW;
    }

    @Override
    public String getTopicName() {
        return TableTopicName.of(CSALESORGANIZATIONDEX.getClassSchema().getName(), null);
    }

    @Override
    public String getViewName() {
        return VIEW;
    }

    @Override
    public Class<?> getClassType() {
        return SalesOrganizationDex.class;
    }

    @Override
    public Class<?> getAvroClassType() {
        return CSALESORGANIZATIONDEX.class;
    }

    @Override
    public SourceSystem getSourceSystem() {
        return SourceSystem.S4;
    }

    @Override
    public TableType getTableType() {
        return TableType.MASTER_DATA;
    }
}
