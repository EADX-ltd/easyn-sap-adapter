package com.eadx.bol.odptokafka.adapter.odp.impl;

import com.eadx.bol.odptokafka.common.exception.BolRuntimeException;
import com.eadx.bol.odptokafka.adapter.dto.odp.sap.TableDescription;
import com.eadx.bol.odptokafka.adapter.dto.odp.sap.ViewCreationDescription;
import com.eadx.bol.odptokafka.adapter.dto.odp.sap.ViewCreationStatus;
import com.eadx.bol.odptokafka.adapter.dto.odp.sap.ViewDescription;
import com.eadx.bol.odptokafka.adapter.odp.OdpConnector;
import com.eadx.bol.odptokafka.adapter.odp.OdpDataProvider;
import com.eadx.bol.odptokafka.adapter.odp.RecordCountFilter;
import com.eadx.bol.odptokafka.adapter.odp.TableType;
import com.eadx.bol.odptokafka.adapter.odp.TableViewFailure;
import com.eadx.bol.odptokafka.adapter.odp.ViewListing;
import com.eadx.bol.odptokafka.adapter.table.TableCatalog;
import com.eadx.bol.odptokafka.adapter.table.TableDefinition;
import com.sap.conn.jco.JCoDestination;
import com.sap.conn.jco.JCoException;
import com.sap.conn.jco.JCoFunction;
import com.sap.conn.jco.JCoParameterList;
import com.sap.conn.jco.JCoTable;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.collections4.CollectionUtils;
import org.apache.commons.lang3.StringUtils;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.stereotype.Component;

import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.stream.IntStream;
import java.util.stream.Stream;

/**
 * {@link OdpConnector} over JCo: each call looks its function module up in the repository of the open destination and
 * executes it synchronously on the calling thread. Active when {@code odp.services.enabled} is {@code true}. The tables
 * it lists views for, and their table types, come from the {@link TableCatalog}, taken lazily: the catalog is built
 * from the per-table beans, which depend on this connector.
 */
@Component
@RequiredArgsConstructor
@org.springframework.boot.autoconfigure.condition.ConditionalOnProperty(name = "odp.services.enabled", havingValue = "true")
@Slf4j
public class OdpConnectorImpl implements OdpConnector {

    public static final String SAP_CONNECTOR_ET_OUT = "ET_OUT";

    private final OdpDataProvider odpDataProvider;

    private final ObjectProvider<TableCatalog> catalog;

    @Override
    public List<ViewDescription> getViewsNamesAndDescription() {
        return getViewsDescriptionsStream()
                .toList();
    }

    @Override
    public ViewListing listViews() {
        List<ViewDescription> views = new ArrayList<>();
        List<TableViewFailure> failures = new ArrayList<>();
        int answered = 0;
        for (TableDefinition definition : catalog.getObject().all()) {
            String table = definition.getTableName();
            try {
                views.addAll(getViewNameAndDescription(table));
                answered++;
            } catch (RuntimeException e) {
                log.warn("view list: table {} failed ({}): {}", table, e.getClass().getSimpleName(), e.getMessage());
                failures.add(new TableViewFailure(table, e));
            }
        }
        return new ViewListing(views, failures, answered);
    }

    @Override
    public ViewCreationDescription createView(String tableName) {
        return createView(tableName, tableTypeOf(tableName));
    }

    /** The table type of the catalog's definition of {@code tableName}; {@code TRANSACTIONAL} for a table it lacks. */
    private TableType tableTypeOf(String tableName) {
        String name = TableCatalog.normalise(tableName);
        return catalog.getObject().all().stream()
                .filter(definition -> name.equals(TableCatalog.normalise(definition.getTableName())))
                .map(TableDefinition::getTableType)
                .findFirst()
                .orElse(TableType.TRANSACTIONAL);
    }

    @Override
    public Long getRecords(String tableName, RecordCountFilter filter) {
        try {
            JCoDestination destination = odpDataProvider.getDestination();
            JCoFunction tableFunction = OdpUtils.requireFunction(odpDataProvider.getJCoRepository(),
                    "ZGET_TABLE_RECORDS", tableName);

            JCoParameterList functionParameters = tableFunction.getImportParameterList();
            functionParameters.setValue("IV_TABLE", tableName);

            if (filter != null) {
                functionParameters.setValue("IV_CONDITION", filter.toCondition());
            }

            tableFunction.execute(destination);
            return tableFunction.getExportParameterList().getLong("RV_RECORDS");
        } catch (JCoException e) {
            throw OdpUtils.sapError("counting records of " + tableName, e);
        }
    }

    @Override
    public ViewCreationDescription createView(String tableName, TableType tableType) {
        try {
            JCoDestination destination = odpDataProvider.getDestination();
            JCoFunction create = OdpUtils.requireFunction(destination.getRepository(), "ZCREATE_CDS", tableName);
            prepareViewCreationFunction(create, tableName, tableType);
            create.execute(destination);

            return extractViewCreationDescription(create, tableName);
        } catch (JCoException e) {
            throw OdpUtils.sapError("creating view " + tableName, e);
        }
    }

    @Override
    public List<TableDescription> getTables(String tableName) {
        try {
            JCoDestination destination = odpDataProvider.getDestination();
            JCoFunction tableNames = OdpUtils.requireFunction(destination.getRepository(), "ZGET_TABLE_NAMES",
                    tableName);
            tableNames.getImportParameterList().setValue("IV_TAB", tableName);
            tableNames.execute(destination);

            return extractTableDescriptions(tableNames);
        } catch (JCoException e) {
            throw OdpUtils.sapError(e);
        }
    }

    private Stream<ViewDescription> getViewsDescriptionsStream() {
        return catalog.getObject().all().stream()
                .map(definition -> getViewNameAndDescription(definition.getTableName()))
                .filter(CollectionUtils::isNotEmpty)
                .flatMap(List::stream);
    }

    @Override
    public List<ViewDescription> getViewNameAndDescription(String tableName) {
        try {
            JCoDestination destination = odpDataProvider.getDestination();
            JCoFunction func = OdpUtils.requireFunction(destination.getRepository(), "ZGET_CDS_VIEW", tableName);
            func.getImportParameterList().setValue("I_VIEW", tableName);
            func.execute(destination);

            List<ViewDescription> views = extractViewDescriptions(func, tableName);
            if (views.isEmpty()) {
                log.warn("no view for table {}", tableName);
            }
            return views;
        } catch (JCoException e) {
            throw OdpUtils.sapError(e);
        }
    }

    private void prepareViewCreationFunction(JCoFunction function, String tableName, TableType tableType) {
        function.getImportParameterList().setValue("IV_TABLE_NAME", tableName);
        if (tableType == TableType.MASTER_DATA) {
            function.getImportParameterList().setValue("IV_MASTER", 'X');
        }
    }

    private ViewCreationDescription extractViewCreationDescription(JCoFunction function, String tableName) {
        String viewName = function.getExportParameterList().getString("EV_DDL_NAME");
        String message = function.getExportParameterList().getString("EV_MESSAGE").trim();
        ViewCreationStatus viewCreationStatus = ViewCreationStatus.fromMessage(message);

        if (Objects.nonNull(viewCreationStatus)) {
            return new ViewCreationDescription()
                    .setView(viewName.trim() + "$E")
                    .setTableName(tableName)
                    .setDescription(String.format("%s: %s", message, tableName))
                    .setViewCreationStatus(viewCreationStatus);
        } else {
            throw BolRuntimeException.withMessage(message);
        }
    }

    private List<ViewDescription> extractViewDescriptions(JCoFunction function, String tableName) {
        JCoTable outTable = function.getTableParameterList().getTable(SAP_CONNECTOR_ET_OUT);

        return IntStream.range(0, outTable.getNumRows())
                .peek(outTable::setRow)
                .mapToObj(i -> outTable.getString("NODENAME"))
                .map(viewName -> new ViewDescription()
                        .setView(viewName)
                        .setAbapView(outTable.getString("DISPLAY_NAME"))
                        .setTableName(tableName)
                        .setDescription(getViewDescription(tableName, viewName, outTable)))
                .toList();
    }

    private static String getViewDescription(String tableName, String viewName, JCoTable outTable) {
        return StringUtils.startsWith(viewName, "Z")
                ? outTable.getString("DESCRIPTION")
                : "Default SAP view for table : " + tableName;
    }

    private List<TableDescription> extractTableDescriptions(JCoFunction function) {
        JCoTable table = function.getTableParameterList().getTable(SAP_CONNECTOR_ET_OUT);
        return IntStream.range(0, table.getNumRows())
                .peek(table::setRow)
                .mapToObj(i -> new TableDescription()
                        .setName(table.getString("TABNAME"))
                        .setDescription(table.getString("DDTEXT")))
                .toList();
    }
}
