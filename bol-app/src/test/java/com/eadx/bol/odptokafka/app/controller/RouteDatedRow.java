package com.eadx.bol.odptokafka.app.controller;

import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.annotation.JsonPropertyOrder;

import java.time.LocalDate;

/**
 * The row of the test-only table {@link RouteTestTables#DATED}: a key, two SAP dates and a SAP integer, the field
 * shapes the sample table lacks. Its JSON properties are named in upper case, as SAP names the columns.
 */
@JsonPropertyOrder({"ID", "DUEDATE", "LEVEL", "CHANGEDON"})
public final class RouteDatedRow {

    @JsonProperty("ID")
    private String id;

    @JsonProperty("DUEDATE")
    private LocalDate dueDate;

    @JsonProperty("LEVEL")
    private Integer level;

    @JsonProperty("CHANGEDON")
    private LocalDate changedOn;

    public String getId() {
        return id;
    }

    public RouteDatedRow setId(String id) {
        this.id = id;
        return this;
    }

    public LocalDate getDueDate() {
        return dueDate;
    }

    public RouteDatedRow setDueDate(LocalDate dueDate) {
        this.dueDate = dueDate;
        return this;
    }

    public Integer getLevel() {
        return level;
    }

    public RouteDatedRow setLevel(Integer level) {
        this.level = level;
        return this;
    }

    public LocalDate getChangedOn() {
        return changedOn;
    }

    public RouteDatedRow setChangedOn(LocalDate changedOn) {
        this.changedOn = changedOn;
        return this;
    }
}
