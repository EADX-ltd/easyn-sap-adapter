package com.eadx.bol.odptokafka.app.controller;

import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.annotation.JsonPropertyOrder;

/**
 * The row of the test-only table {@link RouteTestTables#FLAGGED}: a key, one SAP flag (read as {@link Boolean})
 * and a text, the field shape the sample table lacks.
 */
@JsonPropertyOrder({"ID", "PRIMARYFLAG", "NOTE"})
public final class RouteFlaggedRow {

    @JsonProperty("ID")
    private String id;

    @JsonProperty("PRIMARYFLAG")
    private Boolean primaryFlag;

    @JsonProperty("NOTE")
    private String note;

    public String getId() {
        return id;
    }

    public void setId(String id) {
        this.id = id;
    }

    public Boolean getPrimaryFlag() {
        return primaryFlag;
    }

    public void setPrimaryFlag(Boolean primaryFlag) {
        this.primaryFlag = primaryFlag;
    }

    public String getNote() {
        return note;
    }

    public void setNote(String note) {
        this.note = note;
    }
}
