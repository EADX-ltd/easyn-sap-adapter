package com.eadx.bol.odptokafka.adapter.table;

import com.eadx.bol.odptokafka.adapter.kafka.producer.base.BaseKafkaProducer;
import com.eadx.bol.odptokafka.adapter.kafka.producer.base.KafkaProducer;
import com.eadx.bol.odptokafka.adapter.service.base.OdpService;
import org.springframework.beans.factory.ObjectProvider;

import java.util.List;
import java.util.stream.Stream;

/**
 * Builds a {@link TableCatalog} over test doubles of the per-table services, as Spring builds it over the role's
 * beans; each double answers its table under {@code getSapTableName()}. No producer.
 */
public final class TestTableCatalogs {

    private TestTableCatalogs() {
    }

    public static TableCatalog ofServices(List<? extends OdpService<String, ?, ?>> services) {
        return new TableCatalog(provider(services), provider(List.of()));
    }

    /**
     * A catalog over one producer double per definition, each sending with its definition; no service.
     * The doubles send nothing: template and mapper are absent, so only the definition and table name answer.
     */
    public static TableCatalog ofDefinitions(List<? extends TableDefinition> definitions) {
        List<KafkaProducer<String, Object, Object>> producers = definitions.stream()
                .map(TestTableCatalogs::producer)
                .toList();
        return new TableCatalog(provider(List.of()), provider(producers));
    }

    /** The catalog behind an {@link ObjectProvider} whose {@code getObject()} answers it, as a lazily taken bean. */
    public static ObjectProvider<TableCatalog> lazily(TableCatalog catalog) {
        return new ObjectProvider<>() {
            @Override
            public TableCatalog getObject(Object... args) {
                return catalog;
            }

            @Override
            public TableCatalog getIfAvailable() {
                return catalog;
            }

            @Override
            public TableCatalog getIfUnique() {
                return catalog;
            }

            @Override
            public TableCatalog getObject() {
                return catalog;
            }
        };
    }

    private static KafkaProducer<String, Object, Object> producer(TableDefinition definition) {
        return new BaseKafkaProducer<String, Object, Object>(null, avro -> null, null,
                Object.class, Object.class, null, definition) {
        };
    }

    /** An {@link ObjectProvider} that yields {@code beans} in order; every single-bean lookup is unsupported. */
    public static <T> ObjectProvider<T> provider(List<? extends T> beans) {
        return new ObjectProvider<>() {
            @Override
            public T getObject(Object... args) {
                throw new UnsupportedOperationException();
            }

            @Override
            public T getIfAvailable() {
                throw new UnsupportedOperationException();
            }

            @Override
            public T getIfUnique() {
                throw new UnsupportedOperationException();
            }

            @Override
            public T getObject() {
                throw new UnsupportedOperationException();
            }

            @Override
            public Stream<T> stream() {
                return beans.stream().map(bean -> (T) bean);
            }

            @Override
            public Stream<T> orderedStream() {
                return stream();
            }
        };
    }
}
