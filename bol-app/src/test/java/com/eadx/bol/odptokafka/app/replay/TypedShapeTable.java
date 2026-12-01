package com.eadx.bol.odptokafka.app.replay;

import com.eadx.bol.odptokafka.adapter.enums.SourceSystem;
import com.eadx.bol.odptokafka.adapter.kafka.producer.base.BaseKafkaProducer;
import com.eadx.bol.odptokafka.adapter.mapper.base.AvroDtoMapper;
import com.eadx.bol.odptokafka.adapter.odp.OdpDataProvider;
import com.eadx.bol.odptokafka.adapter.odp.TableType;
import com.eadx.bol.odptokafka.adapter.sample.SampleTable;
import com.eadx.bol.odptokafka.adapter.service.base.AbstractOdpService;
import com.eadx.bol.odptokafka.adapter.service.base.OdpServicePipeline;
import com.eadx.bol.odptokafka.adapter.service.base.OdpServiceTable;
import com.eadx.bol.odptokafka.adapter.service.base.RecordCountCollaborators;
import com.eadx.bol.odptokafka.adapter.service.base.ServiceObjectMappers;
import com.eadx.bol.odptokafka.adapter.table.TableDefinition;
import com.eadx.bol.odptokafka.common.configuration.CommonComponentsConfig;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.apache.avro.Conversion;
import org.apache.avro.Schema;
import org.apache.avro.data.TimeConversions;
import org.apache.avro.specific.SpecificData;
import org.apache.avro.specific.SpecificRecordBase;
import org.springframework.kafka.core.KafkaTemplate;

import java.io.IOException;
import java.time.Instant;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.function.Function;

/**
 * A test-only table for the field shapes the sample table cannot carry (its four fields are all text): a decimal, a
 * date, a timestamp and a SAP flag typed as text, each typed as follows (XSD {@code xs:decimal} as
 * {@link Double} and Avro {@code double}, {@code xsd:date} as {@link LocalDate} and Avro {@code int}/{@code date},
 * {@code xsd:dateTime} as {@link Instant} and Avro {@code long}/{@code timestamp-millis}, a text flag as
 * {@link String}). Its recording is the sample recording with the FETCH page rewritten to these fields; the load runs
 * through {@link AbstractOdpService} with the SAP JSON mapper of {@link CommonComponentsConfig}, as every table's does.
 */
public final class TypedShapeTable {

    /** The table name; invented, it names no SAP object. */
    public static final String TABLE = "ZBOL_SHAPES";
    /** The key field, text. */
    public static final String KEY = "DOCUMENT";
    /** A decimal field. */
    public static final String DECIMAL = "AMOUNT";
    /** A date field. */
    public static final String DATE = "CLEARINGDATE";
    /** A timestamp field. */
    public static final String TIMESTAMP = "CHANGEDAT";
    /** A SAP flag typed as text. */
    public static final String TEXT_FLAG = "STATUSFLAG";
    /** The fields in projection order, after the {@code ODQ_*} columns. */
    public static final List<String> FIELDS = List.of(KEY, DECIMAL, DATE, TIMESTAMP, TEXT_FLAG);

    private static final int ODQ_COLUMNS = 5;

    private TypedShapeTable() {
    }

    /**
     * The sample recording with its FETCH page rewritten: the projection holds the sample's {@code ODQ_*} columns and
     * {@link #FIELDS}; row {@code i} keeps the {@code ODQ_*} cells of the sample's {@code i}-th row that is not a
     * deletion and holds one cell per entry of {@code rows.get(i)}. A field absent from the map is a cell the page
     * omits, SAP's initial value.
     */
    public static List<OdpCallRecords.Call> calls(List<Map<String, String>> rows) throws IOException {
        List<OdpCallRecords.Call> out = new ArrayList<>();
        for (OdpCallRecords.Call c : SampleRecording.calls()) {
            if (!c.function().equals(OdpCallRecords.FETCH)
                    || "X".equals(OdpCallRecords.param(c.json().get("export"), "E_NO_MORE_DATA").asText())) {
                out.add(c);
                continue;
            }
            ObjectNode json = c.json().deepCopy();
            ArrayNode projection = (ArrayNode) OdpCallRecords.param(json.get("tables"), "ET_PROJECTION");
            for (int i = 0; i < ODQ_COLUMNS; i++) {
                if (!projection.get(i).get(0).asText().trim().startsWith("ODQ_")) {
                    throw new AssertionError("table " + SampleRecording.TABLE + ": projection column " + (i + 1)
                            + " is not an ODQ column");
                }
            }
            int changeMode = -1;
            for (int i = 0; i < ODQ_COLUMNS; i++) {
                if (projection.get(i).get(0).asText().trim().equals("ODQ_CHANGEMODE")) {
                    changeMode = i + 1;
                }
            }
            while (projection.size() > ODQ_COLUMNS) {
                projection.remove(ODQ_COLUMNS);
            }
            FIELDS.forEach(f -> projection.addArray().add(f));

            ArrayNode dataSet = (ArrayNode) OdpCallRecords.param(json.get("export"), "ET_DATA_SET");
            List<JsonNode> odqCells = new ArrayList<>();
            for (JsonNode row : dataSet) {
                ArrayNode cells = row.get(0).deepCopy();
                if (!isDeletion(cells, changeMode)) {
                    while (cells.size() > ODQ_COLUMNS) {
                        cells.remove(ODQ_COLUMNS);
                    }
                    odqCells.add(cells);
                }
            }
            if (rows.size() > odqCells.size()) {
                throw new AssertionError("table " + SampleRecording.TABLE + ": the FETCH page has fewer rows that are"
                        + " not deletions than the variant asks");
            }
            dataSet.removeAll();
            for (int i = 0; i < rows.size(); i++) {
                ArrayNode cells = (ArrayNode) odqCells.get(i);
                for (int f = 0; f < FIELDS.size(); f++) {
                    String v = rows.get(i).get(FIELDS.get(f));
                    if (v != null) {
                        cells.addArray().add(String.valueOf(ODQ_COLUMNS + f + 1)).add(v);
                    }
                }
                dataSet.addArray().add(cells);
            }
            out.add(new OdpCallRecords.Call(c.seq(), c.function(), json));
        }
        return out;
    }

    private static boolean isDeletion(JsonNode cells, int changeMode) {
        for (JsonNode cell : cells) {
            if (Integer.parseInt(cell.get(0).asText().trim()) == changeMode) {
                return "D".equals(cell.get(1).asText().trim());
            }
        }
        return false;
    }

    /**
     * The table's service over {@code provider}, its producer sending to {@code template}, its settings bound as
     * {@link OdpReplayRig} binds them, with the given package size; no table hook or SAP record count.
     */
    @SuppressWarnings({"unchecked", "rawtypes"}) // reason: the collecting template is untyped
    public static AbstractOdpService<String, Row, Record> service(OdpDataProvider provider,
                                                                 KafkaTemplate<Object, Object> template,
                                                                 String packageSize) {
        CommonComponentsConfig cfg = new CommonComponentsConfig();
        Definition definition = new Definition();
        Mapper mapper = new Mapper();
        Function<Record, String> keyExtractor = r -> r.document;
        KafkaTemplate<String, Record> typed = (KafkaTemplate) template;
        BaseKafkaProducer<String, Row, Record> producer = new BaseKafkaProducer<String, Row, Record>(typed,
                keyExtractor, mapper, Row.class, Record.class, cfg.objectMapper(), definition) {
        };
        AbstractOdpService<String, Row, Record> svc = new AbstractOdpService<>(
                new OdpServiceTable<>(definition, Row.class, Record.class),
                new OdpServicePipeline<>(provider, mapper, producer),
                new ServiceObjectMappers(cfg.objectMapper(), cfg.sapObjectMapper()),
                new RecordCountCollaborators(null)) {
        };
        OdpReplayRig.bind(svc, OdpReplayRig.CLIENT, packageSize, null, OdpReplayRig.BATCH_SIZE, OdpReplayRig.LOCK_WAIT);
        return svc;
    }

    /**
     * The table's definition, a hand-written {@link TableDefinition}: the view name is the sample's, which the
     * recording's OPEN carries; the topic is the table name in lower case; the source is S/4, the table transactional.
     */
    static final class Definition implements TableDefinition {

        @Override
        public String getTableName() {
            return TABLE;
        }

        @Override
        public String getTopicName() {
            return TABLE.toLowerCase(Locale.ROOT);
        }

        @Override
        public String getViewName() {
            return SampleTable.C_SALESORGANIZATIONDEX.getViewName();
        }

        @Override
        public Class<?> getClassType() {
            return Row.class;
        }

        @Override
        public Class<?> getAvroClassType() {
            return Record.class;
        }

        @Override
        public SourceSystem getSourceSystem() {
            return SourceSystem.S4;
        }

        @Override
        public TableType getTableType() {
            return TableType.TRANSACTIONAL;
        }
    }

    /** The table's DTO: one row as ODP delivers it, the SAP field names as JSON names. */
    public static class Row {
        @JsonProperty(KEY)
        private String document;
        @JsonProperty(DECIMAL)
        private Double amount;
        @JsonProperty(DATE)
        private LocalDate clearingDate;
        @JsonProperty(TIMESTAMP)
        private Instant changedAt;
        @JsonProperty(TEXT_FLAG)
        private String statusFlag;
    }

    /** The table's Avro record, written by hand as the Avro compiler would write it for the schema below. */
    public static class Record extends SpecificRecordBase {
        private static final long serialVersionUID = 1L;
        /** The record's schema: the fields of {@link TypedShapeTable#FIELDS}, every one nullable. */
        public static final Schema SCHEMA$ = new Schema.Parser().parse("{\"type\":\"record\",\"name\":\"Record\","
                + "\"namespace\":\"com.eadx.bol.odptokafka.app.replay.TypedShapeTable\",\"fields\":["
                + "{\"name\":\"" + KEY + "\",\"type\":[\"null\",\"string\"],\"default\":null},"
                + "{\"name\":\"" + DECIMAL + "\",\"type\":[\"null\",\"double\"],\"default\":null},"
                + "{\"name\":\"" + DATE + "\",\"type\":[\"null\",{\"type\":\"int\",\"logicalType\":\"date\"}],"
                + "\"default\":null},"
                + "{\"name\":\"" + TIMESTAMP + "\",\"type\":[\"null\",{\"type\":\"long\","
                + "\"logicalType\":\"timestamp-millis\"}],\"default\":null},"
                + "{\"name\":\"" + TEXT_FLAG + "\",\"type\":[\"null\",\"string\"],\"default\":null}]}");
        private static final Conversion<?>[] CONVERSIONS = {null, null, new TimeConversions.DateConversion(),
                new TimeConversions.TimestampMillisConversion(), null};

        /** The data model with the date and timestamp conversions, as the Avro compiler registers them. */
        private static final SpecificData MODEL$ = new SpecificData();

        static {
            MODEL$.addLogicalTypeConversion(new TimeConversions.DateConversion());
            MODEL$.addLogicalTypeConversion(new TimeConversions.TimestampMillisConversion());
        }

        private String document;
        private Double amount;
        private LocalDate clearingDate;
        private Instant changedAt;
        private String statusFlag;

        @Override
        public Schema getSchema() {
            return SCHEMA$;
        }

        @Override
        public SpecificData getSpecificData() {
            return MODEL$;
        }

        @Override
        public Conversion<?> getConversion(int field) {
            return CONVERSIONS[field];
        }

        @Override
        public Object get(int field) {
            return switch (field) {
                case 0 -> document;
                case 1 -> amount;
                case 2 -> clearingDate;
                case 3 -> changedAt;
                case 4 -> statusFlag;
                default -> throw new IndexOutOfBoundsException("no field " + field);
            };
        }

        @Override
        public void put(int field, Object value) {
            switch (field) {
                case 0 -> document = value == null ? null : value.toString();
                case 1 -> amount = (Double) value;
                case 2 -> clearingDate = (LocalDate) value;
                case 3 -> changedAt = (Instant) value;
                case 4 -> statusFlag = value == null ? null : value.toString();
                default -> throw new IndexOutOfBoundsException("no field " + field);
            }
        }
    }

    /** The table's mapper: DTO to Avro field by field, as the per-table mappers map; the load uses no other method. */
    static final class Mapper implements AvroDtoMapper<Record, Row> {

        @Override
        public Record dtoToAvro(Row dto) {
            Record r = new Record();
            r.document = dto.document;
            r.amount = dto.amount;
            r.clearingDate = dto.clearingDate;
            r.changedAt = dto.changedAt;
            r.statusFlag = dto.statusFlag;
            return r;
        }

        @Override
        public Row avroToDto(Record avro) {
            throw unused();
        }

        @Override
        public Record cloneAvro(Record in) {
            throw unused();
        }

        @Override
        public Row cloneDto(Row in) {
            throw unused();
        }

        @Override
        public void copyAvro(Record existingAvro, Record deltaAvro) {
            throw unused();
        }

        @Override
        public void copyDto(Row target, Row source) {
            throw unused();
        }

        @Override
        public void patchAvro(Record existingAvro, Record deltaAvro) {
            throw unused();
        }

        @Override
        public void patchDto(Row target, Row source) {
            throw unused();
        }

        @Override
        public void patchDtoToAvro(Record target, Row source) {
            throw unused();
        }

        @Override
        public void patchAvroToDto(Row target, Record source) {
            throw unused();
        }

        @Override
        public void copyDtoToAvro(Record target, Row source) {
            throw unused();
        }

        @Override
        public void copyAvroToDto(Row target, Record source) {
            throw unused();
        }

        private static UnsupportedOperationException unused() {
            return new UnsupportedOperationException("the replay load of " + TABLE + " maps DTO to Avro only");
        }
    }
}
