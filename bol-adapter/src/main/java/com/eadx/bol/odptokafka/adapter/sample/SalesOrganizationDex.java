package com.eadx.bol.odptokafka.adapter.sample;

import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.annotation.JsonPropertyOrder;
import jakarta.xml.bind.annotation.XmlAccessType;
import jakarta.xml.bind.annotation.XmlAccessorType;
import jakarta.xml.bind.annotation.XmlElement;
import jakarta.xml.bind.annotation.XmlRootElement;
import jakarta.xml.bind.annotation.XmlType;
import lombok.Data;
import lombok.NoArgsConstructor;

/**
 * Extension point "DTO" of the sample table: one row of {@code C_SalesOrganizationDEX} as ODP delivers it, the
 * CDS elements in upper case as JSON and XML names. The field list is inferred from public SAP documentation and
 * not verified against a system (see {@link SampleTable}).
 */
@JsonPropertyOrder({"SALESORGANIZATION", "SALESORGANIZATIONCURRENCY", "COMPANYCODE", "INTERCOMPANYBILLINGCUSTOMER"})
@XmlAccessorType(XmlAccessType.FIELD)
@XmlType(name = "", propOrder = {"salesOrganization", "salesOrganizationCurrency", "companyCode",
        "intercompanyBillingCustomer"})
@XmlRootElement(name = "CSALESORGANIZATIONDEX")
@Data
@NoArgsConstructor
public class SalesOrganizationDex {

    /** Sales organization, the key (CHAR 4). */
    @XmlElement(name = "SALESORGANIZATION", required = true)
    @JsonProperty("SALESORGANIZATION")
    private String salesOrganization;

    /** Statistics currency of the sales organization (CUKY 5). */
    @XmlElement(name = "SALESORGANIZATIONCURRENCY", required = true)
    @JsonProperty("SALESORGANIZATIONCURRENCY")
    private String salesOrganizationCurrency;

    /** Company code of the sales organization (CHAR 4). */
    @XmlElement(name = "COMPANYCODE", required = true)
    @JsonProperty("COMPANYCODE")
    private String companyCode;

    /** Customer of intercompany billing (CHAR 10). */
    @XmlElement(name = "INTERCOMPANYBILLINGCUSTOMER", required = true)
    @JsonProperty("INTERCOMPANYBILLINGCUSTOMER")
    private String intercompanyBillingCustomer;
}
