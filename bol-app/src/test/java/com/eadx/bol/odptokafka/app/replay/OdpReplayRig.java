package com.eadx.bol.odptokafka.app.replay;

import com.eadx.bol.odptokafka.common.configuration.CommonComponentsConfig;
import com.eadx.bol.odptokafka.adapter.odp.OdpConnector;
import com.eadx.bol.odptokafka.adapter.odp.OdpDataProvider;
import com.eadx.bol.odptokafka.adapter.odp.impl.JcoClientProperties;
import com.eadx.bol.odptokafka.adapter.odp.impl.OdpProperties;
import com.eadx.bol.odptokafka.adapter.kafka.producer.base.KafkaProducer;
import com.eadx.bol.odptokafka.adapter.sample.CSALESORGANIZATIONDEX;
import com.eadx.bol.odptokafka.adapter.sample.SalesOrganizationDex;
import com.eadx.bol.odptokafka.adapter.sample.SalesOrganizationDexKeyExtractor;
import com.eadx.bol.odptokafka.adapter.sample.SalesOrganizationDexMapper;
import com.eadx.bol.odptokafka.adapter.sample.SalesOrganizationDexProducer;
import com.eadx.bol.odptokafka.adapter.sample.SalesOrganizationDexService;
import com.eadx.bol.odptokafka.adapter.sample.SampleTable;
import com.eadx.bol.odptokafka.adapter.service.base.AbstractOdpService;
import com.eadx.bol.odptokafka.adapter.service.base.CsvBatchProperties;
import com.eadx.bol.odptokafka.adapter.service.base.OdpServicePipeline;
import com.eadx.bol.odptokafka.adapter.service.base.OdpServiceTable;
import com.eadx.bol.odptokafka.adapter.service.base.RecordCountCollaborators;
import com.eadx.bol.odptokafka.adapter.service.base.ServiceObjectMappers;
import com.eadx.bol.odptokafka.adapter.service.base.ProducerBatchProperties;
import com.eadx.bol.odptokafka.adapter.service.base.SapProperties;
import com.eadx.bol.odptokafka.adapter.table.TableCatalog;
import org.mapstruct.factory.Mappers;
import org.springframework.kafka.core.KafkaTemplate;

import java.lang.reflect.Constructor;
import java.time.Duration;
import java.util.Arrays;
import java.util.List;
import java.util.ServiceLoader;
import java.util.function.UnaryOperator;

/**
 * The product's own per-table objects, built as Spring would: mapper, key extractor, producer and service with the
 * real {@link CommonComponentsConfig} object mappers; only the JCo side and Kafka are replaced. The sample table's
 * objects are built here from the sample's public classes; any other table's come from the {@link ReplayServiceFactory}
 * that {@link ServiceLoader} finds for it. The load's configuration goes through the service's public settings binding,
 * its collaborators through its public constructor.
 */
public record OdpReplayRig(AbstractOdpService<?, ?, ?> service, CollectingKafkaTemplate template, String topicName,
                          String packageSize) {

    static final String CLIENT = "000";
    static final int BATCH_SIZE = 500;
    static final Duration LOCK_WAIT = Duration.ofMinutes(30);
    private static final SampleTable SAMPLE = SampleTable.C_SALESORGANIZATIONDEX;

    /**
     * The SAP-count collaborator the table's service takes through its public collaborator constructor, and the
     * {@link ReplayTableHook table hook} the built service is attached to; a {@code null} component leaves that collaborator out,
     * as the plain rig does.
     */
    public record Ports(OdpConnector odpConnector, ReplayTableHook tableHook) {

        /** No collaborator: no table hook, and the SAP record count is not reachable. */
        public static final Ports NONE = new Ports(null, null);

        /** Only the given SAP connector, no table hook. */
        public static Ports connector(OdpConnector odpConnector) {
            return new Ports(odpConnector, null);
        }
    }

    public static OdpReplayRig of(String table, OdpDataProvider provider, String packageSize) throws Exception {
        return of(table, provider, packageSize, UnaryOperator.identity(), Ports.NONE);
    }

    /** As {@link #of(String, OdpDataProvider, String)}, with the service built over the given collaborators. */
    public static OdpReplayRig of(String table, OdpDataProvider provider, String packageSize, Ports ports)
            throws Exception {
        return of(table, provider, packageSize, UnaryOperator.identity(), ports);
    }

    /** As {@link #of(String, OdpDataProvider, String)}, with the real producer passed through {@code wrapProducer} first. */
    public static OdpReplayRig of(String table, OdpDataProvider provider, String packageSize,
                           UnaryOperator<Object> wrapProducer) throws Exception {
        return of(table, provider, packageSize, wrapProducer, Ports.NONE);
    }

    /** As {@link #of(String, OdpDataProvider, String, UnaryOperator)}, with the service built over the given collaborators. */
    public static OdpReplayRig of(String table, OdpDataProvider provider, String packageSize,
                                  UnaryOperator<Object> wrapProducer, Ports ports) throws Exception {
        CollectingKafkaTemplate template = new CollectingKafkaTemplate();
        return build(table, provider, packageSize, template, template, wrapProducer, ports);
    }

    /**
     * As {@link #of(String, OdpDataProvider, String)}, with the table's producer built over {@code kafkaTemplate}
     * instead of a collecting one; the rig's {@link #template()} is then {@code null}.
     */
    public static OdpReplayRig of(String table, OdpDataProvider provider, String packageSize,
                                  KafkaTemplate<Object, Object> kafkaTemplate) throws Exception {
        return build(table, provider, packageSize, kafkaTemplate, null, UnaryOperator.identity(), Ports.NONE);
    }

    /**
     * As {@link #of(String, OdpDataProvider, String, KafkaTemplate)}, with the real producer passed through
     * {@code wrapProducer} first.
     */
    public static OdpReplayRig of(String table, OdpDataProvider provider, String packageSize,
                                  KafkaTemplate<Object, Object> kafkaTemplate, UnaryOperator<Object> wrapProducer)
            throws Exception {
        return build(table, provider, packageSize, kafkaTemplate, null, wrapProducer, Ports.NONE);
    }

    /**
     * The rig over a service already built, as Spring builds it, and held by {@code catalog}: the service of
     * {@code table} is rebound with the rig's settings and the given package size, and the rig's topic is the one the
     * catalog's definition of {@code table} names. {@code template} is the template the service's producer sends to.
     */
    public static OdpReplayRig ofCatalog(TableCatalog catalog, String table, CollectingKafkaTemplate template,
                                         String packageSize) {
        AbstractOdpService<?, ?, ?> svc = (AbstractOdpService<?, ?, ?>) catalog.service(table)
                .orElseThrow(() -> new AssertionError("no service for table " + table + " in the catalog"));
        bind(svc, CLIENT, packageSize, null, BATCH_SIZE, LOCK_WAIT);
        return new OdpReplayRig(svc, template, catalog.require(table).getTopicName(), packageSize);
    }

    private static OdpReplayRig build(String table, OdpDataProvider provider, String packageSize,
                                      KafkaTemplate<Object, Object> kafkaTemplate, CollectingKafkaTemplate collecting,
                                      UnaryOperator<Object> wrapProducer, Ports ports) throws Exception {
        ReplayServiceFactory.Built built = SAMPLE.getTableName().equals(table)
                ? sample(provider, kafkaTemplate, wrapProducer, ports)
                : factoryFor(table).build(table, provider, kafkaTemplate, wrapProducer, ports);
        bind(built.service(), CLIENT, packageSize, null, BATCH_SIZE, LOCK_WAIT);
        if (ports.tableHook() != null) {
            ports.tableHook().attach(built.service());
        }
        return new OdpReplayRig(built.service(), collecting, built.topicName(), packageSize);
    }

    /**
     * The sample table's service from the sample's public classes. A producer that {@code wrapProducer} returns as a
     * {@link SalesOrganizationDexProducer} goes into the sample service's constructor; a wrapper over the producer's
     * interfaces goes into a service over the sample's table and pipeline.
     */
    @SuppressWarnings({"unchecked", "rawtypes"}) // reason: the rig's template and wrapper are untyped
    private static ReplayServiceFactory.Built sample(OdpDataProvider provider,
                                                     KafkaTemplate<Object, Object> kafkaTemplate,
                                                     UnaryOperator<Object> wrapProducer, Ports ports) {
        CommonComponentsConfig cfg = new CommonComponentsConfig();
        SalesOrganizationDexMapper mapper = Mappers.getMapper(SalesOrganizationDexMapper.class);
        Object producer = wrapProducer.apply(new SalesOrganizationDexProducer((KafkaTemplate) kafkaTemplate,
                new SalesOrganizationDexKeyExtractor(), mapper, cfg.objectMapper()));
        AbstractOdpService<?, ?, ?> svc = producer instanceof SalesOrganizationDexProducer p
                ? new SalesOrganizationDexService(provider, mapper, p, cfg.objectMapper(), cfg.sapObjectMapper(),
                        ports.odpConnector())
                : new AbstractOdpService<String, SalesOrganizationDex, CSALESORGANIZATIONDEX>(
                        new OdpServiceTable<>(SAMPLE, SalesOrganizationDex.class, CSALESORGANIZATIONDEX.class),
                        new OdpServicePipeline<>(provider, mapper,
                                (KafkaProducer<String, CSALESORGANIZATIONDEX, SalesOrganizationDex>) producer),
                        new ServiceObjectMappers(cfg.objectMapper(), cfg.sapObjectMapper()),
                        new RecordCountCollaborators(ports.odpConnector())) {
                };
        return new ReplayServiceFactory.Built(svc, SAMPLE.getTopicName());
    }

    /** The first {@link ReplayServiceFactory} on the class path that serves {@code table}. */
    private static ReplayServiceFactory factoryFor(String table) {
        return ServiceLoader.load(ReplayServiceFactory.class).stream().map(ServiceLoader.Provider::get)
                .filter(f -> f.serves(table)).findFirst()
                .orElseThrow(() -> new AssertionError("no replay service for table " + table));
    }

    /**
     * Binds the settings to {@code svc} through {@link AbstractOdpService#bindSettings}, the binding Spring calls, with
     * the five settings records built from the given values.
     */
    public static void bind(AbstractOdpService<?, ?, ?> svc, String client, String packageSize, Integer csvBatchSize,
                            int kafkaBatchSize, Duration lockWait) {
        svc.bindSettings(new JcoClientProperties(client, null, null, null, null, null, null, null, null, null),
                new OdpProperties(null, new OdpProperties.Load(lockWait), null), new CsvBatchProperties(csvBatchSize),
                new ProducerBatchProperties(kafkaBatchSize), new SapProperties(packageSize));
    }

    /** Rebinds the rig's service with the given lock wait and the rig's other settings. */
    public void bindLockWait(Duration lockWait) {
        bind(service, CLIENT, packageSize, null, BATCH_SIZE, lockWait);
    }

    /** Rebinds the rig's service with the given Kafka batch size and the rig's other settings. */
    public void bindKafkaBatchSize(int kafkaBatchSize) {
        bind(service, CLIENT, packageSize, null, kafkaBatchSize, LOCK_WAIT);
    }

    /**
     * The service class's public constructor that also takes the SAP connector (seven parameters).
     */
    public static Constructor<?> collaboratorConstructor(Class<?> serviceImpl) {
        return Arrays.stream(serviceImpl.getConstructors()).filter(c -> c.getParameterCount() == 7).findFirst()
                .orElseThrow(() -> new AssertionError(serviceImpl.getName() + " has no public collaborator constructor"));
    }

    static Class<?> cls(String name) throws ClassNotFoundException {
        try {
            return Class.forName(name);
        } catch (ClassNotFoundException e) {
            return Class.forName(name.replace("_", ""));
        }
    }

    /** The package size the capture's OPEN call carried. */
    public static String recordedPackageSize(List<OdpCallRecords.Call> calls) {
        return calls.stream().filter(c -> c.function().equals("RODPS_REPL_ODP_OPEN")).findFirst()
                .map(c -> OdpCallRecords.param(c.json().get("import"), "I_MAXPACKAGESIZE").asText()).orElse("1000000");
    }
}
