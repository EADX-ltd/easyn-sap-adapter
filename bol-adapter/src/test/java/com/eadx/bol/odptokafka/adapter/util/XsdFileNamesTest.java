package com.eadx.bol.odptokafka.adapter.util;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

/**
 * File names, tables and views in the form of the committed XSD files of the adapter
 * ({@code <TABLE>__<VIEW>.xsd}); two of the pairs carry a shortened view name.
 */
class XsdFileNamesTest {

    @ParameterizedTest(name = "L1-02 {0}")
    @DisplayName("L1-02 XSD file name is generated from table and view")
    @CsvSource({
            "TABLEA__ZVCITABLEA$E.xsd, TABLEA, ZVCITABLEA$E",
            "TABLE_BLONGNAME__ZVCITABLE_B001$E.xsd, TABLE_BLONGNAME, ZVCITABLE_B001$E",
            "TABLE_C_LONG_IT__ZVCITABLE_C005$E.xsd, TABLE_C_LONG_IT, ZVCITABLE_C005$E"
    })
    void fileNameIsGenerated(String fileName, String tableName, String viewName) {
        assertEquals(fileName, XsdFileNames.generateXsdFileName(new XsdData(tableName, viewName, null)));
    }

    @ParameterizedTest(name = "L1-02 {0}")
    @DisplayName("L1-02 XSD file name is parsed into table and view")
    @CsvSource({
            "TABLEA__ZVCITABLEA$E.xsd, TABLEA, ZVCITABLEA$E",
            "TABLE_BLONGNAME__ZVCITABLE_B001$E.xsd, TABLE_BLONGNAME, ZVCITABLE_B001$E",
            "TABLE_C_LONG_IT__ZVCITABLE_C005$E.xsd, TABLE_C_LONG_IT, ZVCITABLE_C005$E"
    })
    void fileNameIsParsed(String fileName, String tableName, String viewName) {
        XsdData parsed = XsdFileNames.parseXsdFileName(fileName);

        assertEquals(tableName, parsed.tableName());
        assertEquals(viewName, parsed.viewName());
        assertNull(parsed.xsdContent());
    }

    @Test
    @DisplayName("L1-02 shortened view names parse to their table")
    void shortenedViewNamesParseToTheirTable() {
        assertEquals("TABLE_BLONGNAME",
                XsdFileNames.parseXsdFileName("TABLE_BLONGNAME__ZVCITABLE_B001$E.xsd").tableName());
        assertEquals("TABLE_C_LONG_IT",
                XsdFileNames.parseXsdFileName("TABLE_C_LONG_IT__ZVCITABLE_C005$E.xsd").tableName());
    }
}
