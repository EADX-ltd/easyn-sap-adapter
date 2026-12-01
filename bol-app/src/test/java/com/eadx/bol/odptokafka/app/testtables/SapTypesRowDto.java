package com.eadx.bol.odptokafka.app.testtables;

import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalTime;

/**
 * Test-only DTO of {@link SapTypesRow}: camel-case properties with the Java types a table's DTO holds for each SAP type
 * (boxed numbers and boolean, {@link LocalDate}, {@link LocalTime}, {@link Instant}).
 */
public class SapTypesRowDto {

    private Integer itemNumber;
    private Long routingNumber;
    private Double netAmount;
    private Boolean blockedFlag;
    private LocalDate postingDate;
    private LocalTime entryTime;
    private Instant changedAt;

    public Integer getItemNumber() {
        return itemNumber;
    }

    public void setItemNumber(Integer itemNumber) {
        this.itemNumber = itemNumber;
    }

    public Long getRoutingNumber() {
        return routingNumber;
    }

    public void setRoutingNumber(Long routingNumber) {
        this.routingNumber = routingNumber;
    }

    public Double getNetAmount() {
        return netAmount;
    }

    public void setNetAmount(Double netAmount) {
        this.netAmount = netAmount;
    }

    public Boolean getBlockedFlag() {
        return blockedFlag;
    }

    public void setBlockedFlag(Boolean blockedFlag) {
        this.blockedFlag = blockedFlag;
    }

    public LocalDate getPostingDate() {
        return postingDate;
    }

    public void setPostingDate(LocalDate postingDate) {
        this.postingDate = postingDate;
    }

    public LocalTime getEntryTime() {
        return entryTime;
    }

    public void setEntryTime(LocalTime entryTime) {
        this.entryTime = entryTime;
    }

    public Instant getChangedAt() {
        return changedAt;
    }

    public void setChangedAt(Instant changedAt) {
        this.changedAt = changedAt;
    }
}
