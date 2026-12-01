package com.eadx.bol.odptokafka.app.testtables;

import org.apache.avro.Schema;
import org.apache.avro.data.TimeConversions;
import org.apache.avro.specific.SpecificData;
import org.apache.avro.specific.SpecificRecordBase;

import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalTime;

/**
 * Test-only Avro record with one nullable field per SAP type the sample table lacks (it has String fields only): int,
 * long, double, boolean and the logical types date, time-millis and timestamp-millis. Written by hand in the shape the
 * Avro compiler gives a specific record (schema, model with the time conversions, positional get and put, one getter
 * and setter per upper-case field), so a MapStruct mapper treats it as it treats a table's Avro class. The field
 * names differ from the DTO's property names in more than case, so no getter pair differs by case only.
 */
public class SapTypesRow extends SpecificRecordBase {

    private static final long serialVersionUID = 1L;

    public static final Schema SCHEMA$ = new Schema.Parser().parse("""
            {"type": "record", "name": "SapTypesRow", "namespace": "com.eadx.bol.odptokafka.app.testtables",
             "fields": [
              {"name": "ITEM", "type": ["null", "int"], "default": null},
              {"name": "ROUTING", "type": ["null", "long"], "default": null},
              {"name": "AMOUNT", "type": ["null", "double"], "default": null},
              {"name": "BLOCKED", "type": ["null", "boolean"], "default": null},
              {"name": "POSTED", "type": ["null", {"type": "int", "logicalType": "date"}], "default": null},
              {"name": "ENTERED", "type": ["null", {"type": "int", "logicalType": "time-millis"}], "default": null},
              {"name": "CHANGED", "type": ["null", {"type": "long", "logicalType": "timestamp-millis"}],
               "default": null}
             ]}""");

    private static final SpecificData MODEL$ = new SpecificData();

    static {
        MODEL$.addLogicalTypeConversion(new TimeConversions.DateConversion());
        MODEL$.addLogicalTypeConversion(new TimeConversions.TimeMillisConversion());
        MODEL$.addLogicalTypeConversion(new TimeConversions.TimestampMillisConversion());
    }

    private Integer item;
    private Long routing;
    private Double amount;
    private Boolean blocked;
    private LocalDate posted;
    private LocalTime entered;
    private Instant changed;

    public SapTypesRow() {
    }

    @Override
    public Schema getSchema() {
        return SCHEMA$;
    }

    @Override
    public SpecificData getSpecificData() {
        return MODEL$;
    }

    @Override
    public Object get(int field) {
        return switch (field) {
            case 0 -> item;
            case 1 -> routing;
            case 2 -> amount;
            case 3 -> blocked;
            case 4 -> posted;
            case 5 -> entered;
            case 6 -> changed;
            default -> throw new IndexOutOfBoundsException("Invalid index: " + field);
        };
    }

    @Override
    public void put(int field, Object value) {
        switch (field) {
            case 0 -> item = (Integer) value;
            case 1 -> routing = (Long) value;
            case 2 -> amount = (Double) value;
            case 3 -> blocked = (Boolean) value;
            case 4 -> posted = (LocalDate) value;
            case 5 -> entered = (LocalTime) value;
            case 6 -> changed = (Instant) value;
            default -> throw new IndexOutOfBoundsException("Invalid index: " + field);
        }
    }

    public Integer getITEM() {
        return item;
    }

    public void setITEM(Integer value) {
        this.item = value;
    }

    public Long getROUTING() {
        return routing;
    }

    public void setROUTING(Long value) {
        this.routing = value;
    }

    public Double getAMOUNT() {
        return amount;
    }

    public void setAMOUNT(Double value) {
        this.amount = value;
    }

    public Boolean getBLOCKED() {
        return blocked;
    }

    public void setBLOCKED(Boolean value) {
        this.blocked = value;
    }

    public LocalDate getPOSTED() {
        return posted;
    }

    public void setPOSTED(LocalDate value) {
        this.posted = value;
    }

    public LocalTime getENTERED() {
        return entered;
    }

    public void setENTERED(LocalTime value) {
        this.entered = value;
    }

    public Instant getCHANGED() {
        return changed;
    }

    public void setCHANGED(Instant value) {
        this.changed = value;
    }
}
