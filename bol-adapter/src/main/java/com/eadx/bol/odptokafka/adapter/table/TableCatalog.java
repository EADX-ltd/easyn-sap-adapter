package com.eadx.bol.odptokafka.adapter.table;

import com.eadx.bol.odptokafka.adapter.common.ViewAware;
import com.eadx.bol.odptokafka.adapter.kafka.producer.base.KafkaProducer;
import com.eadx.bol.odptokafka.common.exception.BolValidationException;
import com.eadx.bol.odptokafka.adapter.service.base.OdpService;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.stereotype.Component;

import java.util.Collection;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;

/**
 * The one answer to "the beans of this table": groups each table's ODP service, producer and view bean
 * under its normalised name, built once per Spring context from the per-table beans the role runs (none in a role
 * without them). The catalog alone owns the name rule ({@link #normalise(String)}) and answers a name that is no table
 * with an empty {@link Optional}; each caller maps that to its own outcome.
 */
@Component
public class TableCatalog {

    private final Map<String, SapTable> tables;

    private final Map<String, TableDefinition> definitions;

    /**
     * Builds the catalog from the role's per-table beans, keyed by the normalised {@link ViewAware#getSapTableName()}.
     *
     * @param services  the ODP services of the role
     * @param producers the Kafka producers of the role; a producer without a service gives a table without one,
     *                  and each producer's {@link KafkaProducer#getDefinition()} is the table's definition (a
     *                  producer without one adds none)
     * @throws IllegalStateException when two services, or two producers, claim the same normalised table name, or
     *                               when a service or producer has a blank normalised table name
     */
    public TableCatalog(ObjectProvider<OdpService<String, ?, ?>> services,
                        ObjectProvider<KafkaProducer<String, ?, ?>> producers) {
        Map<String, OdpService<String, ?, ?>> serviceByName = byName(services, "service");
        Map<String, KafkaProducer<String, ?, ?>> producerByName = byName(producers, "producer");
        Map<String, SapTable> byName = new LinkedHashMap<>();
        serviceByName.forEach((name, service) -> byName.put(name, SapTable.of(name, service, producerByName.get(name))));
        producerByName.forEach((name, producer) -> byName.putIfAbsent(name, SapTable.of(name, null, producer)));
        this.tables = Collections.unmodifiableMap(byName);
        Map<String, TableDefinition> definitionByName = new LinkedHashMap<>();
        producerByName.forEach((name, producer) -> {
            TableDefinition definition = producer.getDefinition();
            if (definition != null) {
                definitionByName.put(name, definition);
            }
        });
        this.definitions = Collections.unmodifiableMap(definitionByName);
    }

    /**
     * The name rule of every table lookup: blanks trimmed, upper case, one trailing {@code $} dropped.
     *
     * @param tableName a table name as a caller spells it, may be {@code null}
     * @return the normalised name; empty for {@code null}
     */
    public static String normalise(String tableName) {
        if (tableName == null) {
            return "";
        }
        String name = tableName.trim().toUpperCase(Locale.ROOT);
        return name.endsWith("$") ? name.substring(0, name.length() - 1) : name;
    }

    /**
     * The table of a name.
     *
     * @param tableName the table name in any spelling {@link #normalise(String)} accepts, may be {@code null}
     * @return the table, empty when the name is no table of this role
     */
    public Optional<SapTable> find(String tableName) {
        return Optional.ofNullable(tables.get(normalise(tableName)));
    }

    /**
     * The ODP service of a table.
     *
     * @param tableName the table name in any spelling {@link #normalise(String)} accepts, may be {@code null}
     * @return the table's ODP service, empty when the name is no table of this role or the role runs no service
     *         for it
     */
    public Optional<OdpService<String, ?, ?>> service(String tableName) {
        return find(tableName).flatMap(SapTable::service);
    }

    /**
     * The Kafka producer of a table.
     *
     * @param tableName the table name in any spelling {@link #normalise(String)} accepts, may be {@code null}
     * @return the table's Kafka producer, empty when the name is no table of this role or the role runs no
     *         producer for it
     */
    public Optional<KafkaProducer<String, ?, ?>> producer(String tableName) {
        return find(tableName).flatMap(SapTable::producer);
    }

    /**
     * The definition of a table.
     *
     * @param tableName the table name in any spelling {@link #normalise(String)} accepts, may be {@code null}
     * @return the definition of the table's producer
     * @throws BolValidationException when the name is no table with a definition in this role, with the message
     *                                {@code "Unknown table name: " + tableName}
     */
    public TableDefinition require(String tableName) {
        TableDefinition definition = definitions.get(normalise(tableName));
        if (definition == null) {
            throw new BolValidationException("Unknown table name: " + tableName);
        }
        return definition;
    }

    /**
     * The definition of every table of the role, one per producer that has one, in bean order.
     *
     * @return the definitions, unmodifiable, empty in a role without producers
     */
    public List<TableDefinition> all() {
        return List.copyOf(definitions.values());
    }

    /**
     * Every table of the role.
     *
     * @return the tables, unmodifiable, empty in a role without per-table beans
     */
    public Collection<SapTable> tables() {
        return tables.values();
    }

    private static <T extends ViewAware> Map<String, T> byName(ObjectProvider<T> beans, String role) {
        Map<String, T> byName = new LinkedHashMap<>();
        beans.orderedStream().forEach(bean -> {
            String name = normalise(bean.getSapTableName());
            if (name.isEmpty()) {
                throw new IllegalStateException("table " + role + " " + bean.getClass().getName()
                        + " has a blank table name");
            }
            T earlier = byName.putIfAbsent(name, bean);
            if (earlier != null) {
                throw new IllegalStateException("two table " + role + "s claim one table: '"
                        + earlier.getSapTableName() + "' (" + earlier.getClass().getName() + ") and '"
                        + bean.getSapTableName() + "' (" + bean.getClass().getName() + ")");
            }
        });
        return byName;
    }
}
