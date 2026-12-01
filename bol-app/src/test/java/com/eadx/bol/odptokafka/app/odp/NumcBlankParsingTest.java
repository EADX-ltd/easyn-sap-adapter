package com.eadx.bol.odptokafka.app.odp;

import com.eadx.bol.odptokafka.app.testtables.NumcRow;
import com.eadx.bol.odptokafka.common.configuration.CommonComponentsConfig;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.HashMap;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

/**
 * A NUMC field arrives from SAP as text; the ODP row reader trims every value, so a blank NUMC
 * reaches the mapper as an empty string. The SAP mapper, called exactly as
 * {@code AbstractOdpService.convertToDto} calls it, must read that as no value instead of failing.
 * The row is the test-only {@link NumcRow} (the sample table has no NUMC field).
 */
class NumcBlankParsingTest {

    @Test
    @DisplayName("a blank NUMC value parses as no value")
    void blankNumcParsesAsNoValue() {
        ObjectMapper sapMapper = new CommonComponentsConfig().sapObjectMapper();
        Map<String, String> row = new HashMap<>();
        row.put("DOCUMENTNUMBER", "X");
        row.put("ITEM", "");
        row.put("FISCALYEAR", "");
        row.put("ROUTINGNUMBER", "");

        NumcRow dto = assertDoesNotThrow(() -> sapMapper.convertValue(row, NumcRow.class),
                "row with blank NUMC fields ITEM, FISCALYEAR, ROUTINGNUMBER must parse");

        assertAll(
                () -> assertNull(dto.getItemNumber(), "ITEM (NUMC 3, Integer) blank must read as null"),
                () -> assertNull(dto.getFiscalYear(), "FISCALYEAR (NUMC 4, Integer) blank must read as null"),
                () -> assertNull(dto.getRoutingNumber(), "ROUTINGNUMBER (NUMC 10, Long) blank must read as null"),
                () -> assertEquals("X", dto.getDocumentNumber(), "DOCUMENTNUMBER (text) must keep its value"));
    }
}
