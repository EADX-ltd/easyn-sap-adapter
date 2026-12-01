package com.eadx.bol.odptokafka.app.testtables;

import com.fasterxml.jackson.annotation.JsonProperty;

/**
 * Test-only DTO of a row with NUMC fields: NUMC 3 and NUMC 4 as {@link Integer}, NUMC 10 as {@link Long}, each named
 * by its upper-case SAP field name in {@link JsonProperty} as a table's DTO names it, plus one text field.
 */
public class NumcRow {

    @JsonProperty("DOCUMENTNUMBER")
    private String documentNumber;

    /** NUMC 3. */
    @JsonProperty("ITEM")
    private Integer itemNumber;

    /** NUMC 4. */
    @JsonProperty("FISCALYEAR")
    private Integer fiscalYear;

    /** NUMC 10. */
    @JsonProperty("ROUTINGNUMBER")
    private Long routingNumber;

    public String getDocumentNumber() {
        return documentNumber;
    }

    public void setDocumentNumber(String documentNumber) {
        this.documentNumber = documentNumber;
    }

    public Integer getItemNumber() {
        return itemNumber;
    }

    public void setItemNumber(Integer itemNumber) {
        this.itemNumber = itemNumber;
    }

    public Integer getFiscalYear() {
        return fiscalYear;
    }

    public void setFiscalYear(Integer fiscalYear) {
        this.fiscalYear = fiscalYear;
    }

    public Long getRoutingNumber() {
        return routingNumber;
    }

    public void setRoutingNumber(Long routingNumber) {
        this.routingNumber = routingNumber;
    }
}
