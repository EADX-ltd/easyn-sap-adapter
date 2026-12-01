package com.eadx.bol.odptokafka.adapter.service.base;

import com.eadx.bol.odptokafka.adapter.table.TableDefinition;
import com.eadx.bol.odptokafka.adapter.kafka.producer.base.KafkaProducer;
import com.eadx.bol.odptokafka.adapter.mapper.base.AvroDtoMapper;
import com.eadx.bol.odptokafka.adapter.odp.OdpConnector;
import com.eadx.bol.odptokafka.adapter.odp.OdpDataProvider;
import com.eadx.bol.odptokafka.adapter.odp.impl.JcoClientProperties;
import com.eadx.bol.odptokafka.adapter.odp.impl.OdpProperties;
import com.eadx.bol.odptokafka.common.metrics.MeterTags;
import com.fasterxml.jackson.databind.JsonMappingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import jakarta.annotation.PreDestroy;
import lombok.Getter;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.lang3.exception.ExceptionUtils;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.context.properties.EnableConfigurationProperties;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.ReentrantLock;

import static org.apache.commons.lang3.StringUtils.isNotBlank;

/**
 * The per-table ODP service, composed from parts: {@link OdpExtractor} reads SAP, {@link KafkaBatchSender} sends to the
 * table's producer, {@link TableLoadGate} holds the table lock. The per-table classes bind the type parameters,
 * through a subclass that adds the reads of a record by its key.
 *
 * @param <KEY> the Avro key type of the table's topic
 * @param <DTO> the table's ODP row DTO
 * @param <AVRO> the table's Avro value type
 */
@Slf4j
@EnableConfigurationProperties({JcoClientProperties.class, OdpProperties.class, CsvBatchProperties.class,
        ProducerBatchProperties.class, SapProperties.class})
public abstract class AbstractOdpService<KEY, DTO, AVRO> implements OdpService<KEY, DTO, AVRO> {

    // the pointers opened and not yet closed; owned here so that every extractor of this service shares them
    private final List<String> openedConnections = new CopyOnWriteArrayList<>();

    @Getter
    protected final TableDefinition viewClassType;
    private final Class<DTO> clazz;
    private final Class<AVRO> avroClass;
    protected final OdpDataProvider odpDataProvider;
    protected final AvroDtoMapper<AVRO, DTO> mapper;
    protected final KafkaProducer<KEY, AVRO, DTO> producer;
    protected final ObjectMapper objectMapper;
    protected final ObjectMapper sapObjectMapper;

    // bound once by bindSettings, which Spring calls and tools and tests outside Spring call too
    private int packageSizeBytes;
    private CsvBatchProperties csvBatchProperties;
    private String jcoClientClient;
    // one converter per service and client setting (DtoConverter is immutable); built on the first conversion after
    // construction or after bindSettings
    private DtoConverter<DTO> dtoConverter;
    private int kafkaBatchSize;
    private Duration lockWait;

    // null when built through the constructor without it
    private final OdpConnector odpConnector;

    private final LoadCounters counters = new LoadCounters();
    private static final int MAX_PENDING_ERRORS = 20;
    private static final String LOCK_WAIT_NOT_SET = "Property odp.load.lock-wait is not set";

    private final AtomicReference<PendingErrors> pendingErrors = new AtomicReference<>(PendingErrors.NONE);

    private final TableLoadGate<KEY, DTO, AVRO> loadGate = new TableLoadGate<>();

    /**
     * Builds the service without the ODP connector, for use outside Spring.
     *
     * @param table    the table's view and row types
     * @param pipeline the collaborators the table's rows pass through
     * @param mappers  the default and the SAP JSON mapper
     */
    protected AbstractOdpService(OdpServiceTable<DTO, AVRO> table, OdpServicePipeline<KEY, AVRO, DTO> pipeline,
                                 ServiceObjectMappers mappers) {
        this(table, pipeline, mappers, RecordCountCollaborators.NONE);
    }

    /**
     * Builds the service with its SAP record-count collaborator; the per-table classes call
     * this from their Spring constructor.
     *
     * @param table        the table's view and row types
     * @param pipeline     the collaborators the table's rows pass through
     * @param mappers      the default and the SAP JSON mapper
     * @param recordCounts the SAP record-count collaborator
     */
    protected AbstractOdpService(OdpServiceTable<DTO, AVRO> table, OdpServicePipeline<KEY, AVRO, DTO> pipeline,
                                 ServiceObjectMappers mappers, RecordCountCollaborators recordCounts) {
        this.viewClassType = table.viewClassType();
        this.clazz = table.dtoClass();
        this.avroClass = table.avroClass();
        this.odpDataProvider = pipeline.odpDataProvider();
        this.mapper = pipeline.mapper();
        this.producer = pipeline.producer();
        this.objectMapper = mappers.objectMapper();
        this.sapObjectMapper = mappers.sapObjectMapper();
        this.odpConnector = recordCounts.odpConnector();
    }

    /**
     * Sets the maximum ODP package size from {@code sap.package-size-bytes} ({@code SAP_PACKAGE_SIZE}), parsed once
     * here so that a bad setting stops start-up instead of failing each load.
     *
     * @param value the package size in bytes as configured
     * @throws IllegalStateException if the value is not an integer, naming the property
     */
    public void setPackageSizeBytes(String value) {
        String message = "Property sap.package-size-bytes (SAP_PACKAGE_SIZE) must be an integer number of bytes";
        if (value == null) {
            throw new IllegalStateException(message);
        }
        try {
            this.packageSizeBytes = Integer.parseInt(value.trim());
        } catch (NumberFormatException e) {
            throw new IllegalStateException(message, e);
        }
    }

    /**
     * Takes the settings Spring binds for this service: the SAP client, the table-lock wait, the CSV and Kafka batch
     * sizes and the ODP package size.
     *
     * @param jcoClient     the logon settings; {@code jco.client.client} is the SAP client
     * @param odp           the ODP settings; {@code odp.load.lock-wait} is the table-lock wait
     * @param csvBatch      the CSV batch setting {@code csv.file.batch.size}
     * @param producerBatch the Kafka batch setting {@code kafka.producer.batch.size}
     * @param sap           the SAP setting {@code sap.package-size-bytes}, parsed by
     *                      {@link #setPackageSizeBytes(String)}
     * @throws IllegalStateException if {@code odp.load.lock-wait} is not set or the package size is not an integer
     */
    @Autowired
    public void bindSettings(JcoClientProperties jcoClient, OdpProperties odp, CsvBatchProperties csvBatch,
                      ProducerBatchProperties producerBatch, SapProperties sap) {
        if (odp.load().lockWait() == null) {
            throw new IllegalStateException(LOCK_WAIT_NOT_SET);
        }
        this.jcoClientClient = jcoClient.client();
        this.dtoConverter = null;
        this.lockWait = odp.load().lockWait();
        this.csvBatchProperties = csvBatch;
        this.kafkaBatchSize = producerBatch.size();
        setPackageSizeBytes(sap.packageSizeBytes());
    }

    /**
     * The CSV batch setting {@code csv.file.batch.size} as {@link #bindSettings} took it, for subclasses that export
     * the table as CSV.
     *
     * @return the CSV batch setting; {@code null} until {@link #bindSettings} has run
     */
    protected CsvBatchProperties getCsvBatchProperties() {
        return csvBatchProperties;
    }

    /** The pointers this service opened and has not closed yet, for tests in this package. */
    List<String> openedConnections() {
        return List.copyOf(openedConnections);
    }

    /**
     * Closes, at shutdown, every extraction pointer this service opened and has not closed, one RFC call each; a
     * failed close is logged, never thrown.
     */
    @PreDestroy
    public void destroy() {
        extractor().closeAll();
    }

    @Override
    public void resetDelta() {
        loadGate.runIfFree(getTableName(), () -> extractor().reset());
    }

    @Override
    public String openConnection(String extractionMode) {
        return extractor().open(extractionMode, packageSizeBytes);
    }

    @Override
    public void closeConnection(String pointer) {
        extractor().close(pointer);
    }

    /** The SAP extraction part, built per call so it reads the current destination and table. */
    private OdpExtractor extractor() {
        return new OdpExtractor(odpDataProvider, viewClassType, getTableName(), openedConnections);
    }

    /**
     * {@inheritDoc}
     *
     * @return the table name as the view class carries it; an {@code NSDM_V_} table keeps its prefix
     */
    @Override
    public String getSapTableName() {
        return viewClassType.getTableName();
    }

    @Override
    public LoadCounters loadCounters() {
        return counters;
    }

    /** The load id of the load that holds the table lock, or {@code null} when none runs or it has no id. */
    public Long getCurrentLoadId() {
        return loadGate.currentLoadId();
    }

    @Override
    public String getViewName() {
        return viewClassType.getViewName();
    }

    @Override
    public String getTableName() {
        return MeterTags.table(viewClassType.getTableName());
    }

    @Override
    public Optional<String> getError() {
        PendingErrors taken = pendingErrors.getAndSet(PendingErrors.NONE);
        return taken.isEmpty() ? Optional.empty() : Optional.of(taken.render());
    }

    @Override
    public void setError(String error) {
        if (isNotBlank(error)) {
            pendingErrors.updateAndGet(pending -> pending.add(error, MAX_PENDING_ERRORS));
        }
    }

    /** The table lock; test access only, through {@code OdpServiceTestAccess} in this package. */
    ReentrantLock tableLock() {
        return loadGate.lock();
    }

    /**
     * {@inheritDoc}
     *
     * @throws IllegalStateException if the table-lock wait {@code odp.load.lock-wait} was never bound
     */
    @Override
    public long loadBatches(ExtractionMode extractionMode, Long loadId) {
        if (lockWait == null) {
            throw new IllegalStateException(LOCK_WAIT_NOT_SET);
        }
        return loadGate.load(extractionMode, loadId, getTableName(), this::loadInternal, lockWait);
    }

    @Override
    public OptionalLong tryLoadBatches(ExtractionMode extractionMode) {
        return loadGate.tryLoad(extractionMode, getTableName(), this::loadInternal);
    }

    /** Loads the table; only {@link #loadBatches}, which holds the table lock, may call it. */
    protected long loadInternal(ExtractionMode extractionMode) {
        if (!loadGate.heldByCurrentThread()) {
            throw new IllegalStateException("load of " + getTableName() + " outside its table lock");
        }
        try {
            KafkaBatchSender<KEY, DTO, AVRO> sender =
                    new KafkaBatchSender<>(producer, kafkaBatchSize, loadGate.currentLoadId());
            long allDataCount = extractor().extract(extractionMode.name(), packageSizeBytes,
                    row -> sender.add(convertToDto(row.values()), row.deleted()), sender::finish);
            // counted only after the whole load was sent
            counters.add(allDataCount);
            if (allDataCount > 0) {
                log.info("Loading {} new entries for {} with load id {}", allDataCount, getTableName(),
                        loadGate.currentLoadId());
            }
            return allDataCount;
        } catch (Exception e) {
            // a load listener still reads the stack trace through getError(); the caller logs the thrown failure
            setError(ExceptionUtils.getStackTrace(e));
            throw new OdpLoadException(getTableName(), e);
        }
    }

    @Override
    public void addLoadWrapper(OdpLoadWrapper<KEY, DTO, AVRO> loadWrapper) {
        loadGate.addLoadWrapper(loadWrapper);
    }

    @Override
    public Long getSapRecordCount(String field, String operator, String value) {
        return recordCount().count(field, operator, value);
    }

    @Override
    public Long getSapRecordCount() {
        return recordCount().countAll();
    }

    /** The SAP record count part, built per call so it reads the current connector. */
    private SapRecordCount recordCount() {
        return new SapRecordCount(odpConnector, viewClassType.getTableName(), clazz);
    }

    @Override
    public DTO convertToDto(Map<String, String> dataMap) throws JsonMappingException {
        if (dtoConverter == null) {
            dtoConverter = newDtoConverter();
        }
        return dtoConverter.convert(dataMap);
    }

    /** The row converter of this table for the current client setting. */
    private DtoConverter<DTO> newDtoConverter() {
        return new DtoConverter<>(sapObjectMapper, clazz, getTableName(), jcoClientClient);
    }
}
