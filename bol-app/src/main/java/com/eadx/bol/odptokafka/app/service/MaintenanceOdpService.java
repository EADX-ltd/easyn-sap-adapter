package com.eadx.bol.odptokafka.app.service;

import com.eadx.bol.odptokafka.adapter.table.SapTable;
import com.eadx.bol.odptokafka.adapter.table.TableCatalog;
import com.eadx.bol.odptokafka.app.error.http.BolHttpException;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;

/**
 * Maintenance operations on the ODP services of the role's tables, looked up by table name. Exists only on a role
 * with {@code odp.services.enabled=true}.
 */
@Service
@RequiredArgsConstructor
@org.springframework.boot.autoconfigure.condition.ConditionalOnProperty(name = "odp.services.enabled", havingValue = "true")
public class MaintenanceOdpService {

    /** The role's tables, looked up by any spelling of the name the catalog accepts. */
    private final TableCatalog tables;

    /**
     * Resets the delta subscription of the table, the one its loads use (same subscriber and process).
     *
     * @param tableName the table name, without the {@code ZVCI} prefix of the view, in any spelling
     *                  {@link TableCatalog#normalise(String)} accepts
     * @throws BolHttpException 400 when no ODP service serves the table; no SAP call is made then
     */
    public void resetDelta(String tableName) {
        tables.find(tableName)
                .flatMap(SapTable::service)
                .orElseThrow(() -> BolHttpException.badRequest("Invalid table name: " + tableName))
                .resetDelta();
    }
}
