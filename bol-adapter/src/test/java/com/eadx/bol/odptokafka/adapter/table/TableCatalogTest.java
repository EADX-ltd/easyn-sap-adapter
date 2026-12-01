package com.eadx.bol.odptokafka.adapter.table;

import com.eadx.bol.odptokafka.adapter.common.FixedViewClassType;
import com.eadx.bol.odptokafka.adapter.enums.SourceSystem;
import com.eadx.bol.odptokafka.adapter.kafka.producer.base.BaseKafkaProducer;
import com.eadx.bol.odptokafka.adapter.kafka.producer.base.KafkaProducer;
import com.eadx.bol.odptokafka.adapter.mapper.base.IdentityAvroDtoMapper;
import com.eadx.bol.odptokafka.adapter.odp.TableType;
import com.eadx.bol.odptokafka.common.exception.BolValidationException;
import com.eadx.bol.odptokafka.adapter.service.base.FakeOdpService;
import com.eadx.bol.odptokafka.adapter.service.base.OdpService;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Optional;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The table catalog over two stub tables (T001, T002): one answer per table name whatever its blanks, case or
 * trailing {@code $}, an empty answer for a name that is no table, and a context failure for two beans of one table.
 * The beans are real: {@link FakeOdpService}s, and producers that name their table through a {@link FixedViewClassType}
 * and are never asked to send.
 */
class TableCatalogTest {

    private static final TableDefinition S4_DEFINITION = new TestDefinition("MARA", "VIEW_MARA", "CPT_MARA",
            SourceSystem.S4, TableType.MASTER_DATA);
    private static final TableDefinition CSV_DEFINITION = new TestDefinition("ZCSV", "VIEW_ZCSV", "CPT_ZCSV",
            SourceSystem.CSV, TableType.TRANSACTIONAL);

    private final OdpService<String, Object, Object> t001Service = service("T001");
    private final OdpService<String, Object, Object> t002Service = service("T002");
    private final KafkaProducer<String, Object, Object> t001Producer = producer("T001");
    private final KafkaProducer<String, Object, Object> t002Producer = producer("T002");

    private final TableCatalog catalog = new TableCatalog(
            TestTableCatalogs.provider(List.of(t001Service, t002Service)),
            TestTableCatalogs.provider(List.of(t001Producer, t002Producer)));

    @Test
    @DisplayName("T001, ' t001 ', 'T001$' and 't001$ ' name the same table, with its service and producer")
    void spellingsOfOneNameFindTheSameTable() {
        SapTable exact = catalog.find("T001").orElseThrow();

        for (String spelling : List.of(" t001 ", "T001$", "t001$ ")) {
            assertSame(exact, catalog.find(spelling).orElseThrow(), "table for '" + spelling + "'");
        }
        assertEquals("T001", exact.name());
        assertSame(t001Service, exact.service().orElseThrow());
        assertSame(t001Producer, exact.producer().orElseThrow());
    }

    @Test
    @DisplayName("an unknown, blank or null name finds no table")
    void unknownBlankOrNullFindsNothing() {
        assertEquals(Optional.empty(), catalog.find("T999"));
        assertEquals(Optional.empty(), catalog.find("   "));
        assertEquals(Optional.empty(), catalog.find(null));
    }

    @Test
    @DisplayName("tables() holds exactly the two tables")
    void tablesHoldsTheTwoTables() {
        assertEquals(List.of("T001", "T002"), catalog.tables().stream().map(SapTable::name).sorted().toList());
    }

    @Test
    @DisplayName("all() lists the definition of every producer")
    void allListsTheDefinitionOfEveryProducer() {
        TableCatalog withDefinitions = catalogOfProducers(List.of(producer(S4_DEFINITION), producer(CSV_DEFINITION)));

        assertEquals(List.of(S4_DEFINITION, CSV_DEFINITION), withDefinitions.all());
    }

    @Test
    @DisplayName("require finds a definition by any spelling of its table name")
    void requireFindsADefinitionByAnySpelling() {
        TableCatalog withDefinitions = catalogOfProducers(List.of(producer(S4_DEFINITION), producer(CSV_DEFINITION)));

        for (String spelling : List.of("MARA", " mara ", "mara$")) {
            assertSame(S4_DEFINITION, withDefinitions.require(spelling), "definition for '" + spelling + "'");
        }
        assertSame(CSV_DEFINITION, withDefinitions.require("ZCSV"));
    }

    @Test
    @DisplayName("require of an unknown table name throws a validation error naming it")
    void requireOfAnUnknownNameThrows() {
        TableCatalog withDefinitions = catalogOfProducers(List.of(producer(S4_DEFINITION), producer(CSV_DEFINITION)));

        BolValidationException failure = assertThrows(BolValidationException.class,
                () -> withDefinitions.require("NOSUCHTABLE"));

        assertEquals("Unknown table name: NOSUCHTABLE", failure.getMessage());
    }

    @Test
    @DisplayName("a producer without a definition adds none")
    void producerWithoutDefinitionAddsNone() {
        KafkaProducer<String, Object, Object> withoutDefinition =
                new BaseKafkaProducer<String, Object, Object>(null, avro -> null, new IdentityAvroDtoMapper<>(),
                        Object.class, Object.class, null, new FixedViewClassType("KNB5", "CPT_KNB5")) {
                    @Override
                    public TableDefinition getDefinition() {
                        return null;
                    }
                };
        TableCatalog withOneDefinition = catalogOfProducers(List.of(producer(S4_DEFINITION), withoutDefinition));

        assertEquals(List.of(S4_DEFINITION), withOneDefinition.all());
        assertThrows(BolValidationException.class, () -> withOneDefinition.require("KNB5"));
    }

    @Test
    @DisplayName("a producer without a service gives a table with no service")
    void producerWithoutServiceGivesTableWithoutService() {
        KafkaProducer<String, Object, Object> knb5Producer = producer("KNB5");
        TableCatalog withLoneProducer = new TableCatalog(
                TestTableCatalogs.provider(List.of(t001Service)),
                TestTableCatalogs.provider(List.of(t001Producer, knb5Producer)));

        SapTable knb5 = withLoneProducer.find("knb5").orElseThrow();

        assertSame(knb5Producer, knb5.producer().orElseThrow());
        assertTrue(knb5.service().isEmpty(), "service of KNB5");
    }

    @Test
    @DisplayName("two services claiming T001 and ' t001' fail the catalog, naming both")
    void twoServicesOfOneTableFail() {
        OdpService<String, Object, Object> second = service(" t001");

        IllegalStateException failure = assertThrows(IllegalStateException.class, () -> new TableCatalog(
                TestTableCatalogs.provider(List.of(t001Service, second)),
                TestTableCatalogs.provider(List.of())));

        assertTrue(failure.getMessage().contains("'T001'"), failure.getMessage());
        assertTrue(failure.getMessage().contains("' t001'"), failure.getMessage());
    }

    @Test
    @DisplayName("a service with a blank table name is refused, naming its class")
    void serviceWithBlankNameIsRefused() {
        OdpService<String, Object, Object> blank = service("  ");

        IllegalStateException failure = assertThrows(IllegalStateException.class, () -> new TableCatalog(
                TestTableCatalogs.provider(List.of(t001Service, blank)),
                TestTableCatalogs.provider(List.of())));

        assertTrue(failure.getMessage().contains(blank.getClass().getName()), "message names the bean class");
    }

    @Test
    @DisplayName("a producer with a blank table name is refused, naming its class")
    void producerWithBlankNameIsRefused() {
        KafkaProducer<String, Object, Object> blank = producer("$");

        IllegalStateException failure = assertThrows(IllegalStateException.class, () -> new TableCatalog(
                TestTableCatalogs.provider(List.of(t001Service)),
                TestTableCatalogs.provider(List.of(t001Producer, blank))));

        assertTrue(failure.getMessage().contains(blank.getClass().getName()), "message names the bean class");
    }

    private static TableCatalog catalogOfProducers(List<KafkaProducer<String, Object, Object>> producers) {
        return new TableCatalog(TestTableCatalogs.provider(List.of()), TestTableCatalogs.provider(producers));
    }

    private static KafkaProducer<String, Object, Object> producer(TableDefinition definition) {
        return new BaseKafkaProducer<String, Object, Object>(null, avro -> null, new IdentityAvroDtoMapper<>(),
                Object.class, Object.class, null, definition) {
        };
    }

    private static OdpService<String, Object, Object> service(String table) {
        return FakeOdpService.named(table);
    }

    private static KafkaProducer<String, Object, Object> producer(String table) {
        return new BaseKafkaProducer<String, Object, Object>(null, avro -> null, new IdentityAvroDtoMapper<>(),
                Object.class, Object.class, null, new FixedViewClassType(table, "CPT_" + table)) {
        };
    }

    /**
     * A test-only table definition: names, source and table type as given, {@link Object} for both class types.
     */
    private record TestDefinition(String tableName, String viewName, String topicName, SourceSystem sourceSystem,
                                  TableType tableType) implements TableDefinition {

        @Override
        public String getTableName() {
            return tableName;
        }

        @Override
        public String getTopicName() {
            return topicName;
        }

        @Override
        public String getViewName() {
            return viewName;
        }

        @Override
        public Class<?> getClassType() {
            return Object.class;
        }

        @Override
        public Class<?> getAvroClassType() {
            return Object.class;
        }

        @Override
        public SourceSystem getSourceSystem() {
            return sourceSystem;
        }

        @Override
        public TableType getTableType() {
            return tableType;
        }
    }
}
