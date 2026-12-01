package com.eadx.bol.odptokafka.adapter.odp;

import com.eadx.bol.odptokafka.common.exception.BolRuntimeException;
import com.eadx.bol.odptokafka.common.exception.BolValidationException;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The record-count filter is built only from a field of the table, an operator of a closed list and a
 * value rendered as one character literal.
 */
class RecordCountFilterTest {

    private static final String TABLE = "C_SALESORGANIZATIONDEX";

    /** The field names of the sample table, from the committed Avro schema {@code C_SalesOrganizationDEX.avsc}. */
    private static final Set<String> FIELDS = Set.of("SALESORGANIZATION", "SALESORGANIZATIONCURRENCY", "COMPANYCODE",
            "INTERCOMPANYBILLINGCUSTOMER");

    private static String render(String field, String operator, String value) {
        return RecordCountFilter.of(TABLE, FIELDS, field, operator, value).toCondition();
    }

    private static BolRuntimeException rejected(String field, String operator, String value) {
        BolRuntimeException failure =
                assertThrows(BolRuntimeException.class, () -> RecordCountFilter.of(TABLE, FIELDS, field, operator, value));
        return assertInstanceOf(BolValidationException.class, failure);
    }

    @Test
    @DisplayName("a field, operator and value render as one Open SQL condition")
    void rendersCondition() {
        assertEquals("SALESORGANIZATION = '0001'", render("SALESORGANIZATION", "EQ", "0001"));
    }

    @Test
    @DisplayName("field and operator are matched case-insensitively")
    void caseInsensitive() {
        assertEquals("SALESORGANIZATION = '0001'", render("salesorganization", "eq", "0001"));
    }

    @ParameterizedTest(name = "operator {0} renders as {1}")
    @CsvSource(delimiter = '|', value = {"EQ|=", "NE|<>", "LT|<", "LE|<=", "GT|>", "GE|>="})
    void operators(String operator, String symbol) {
        assertEquals("SALESORGANIZATION " + symbol + " '0001'", render("SALESORGANIZATION", operator, "0001"));
    }

    @Test
    @DisplayName("a quote in the value is doubled")
    void quoteDoubled() {
        assertEquals("SALESORGANIZATIONCURRENCY = 'O''B'", render("SALESORGANIZATIONCURRENCY", "EQ", "O'B"));
    }

    @Test
    @DisplayName("a condition smuggled in the value stays inside one literal")
    void injectionInValueStaysLiteral() {
        assertEquals("SALESORGANIZATION = '0001'' OR ''1'' = ''1'", render("SALESORGANIZATION", "EQ", "0001' OR '1' = '1"));
    }

    @Test
    @DisplayName("a condition passed as the field is rejected")
    void conditionAsFieldRejected() {
        rejected("1 = 1 OR 1 = 1", "EQ", "1");
    }

    @Test
    @DisplayName("a field not in the table is rejected with a message naming the table, not the input")
    void unknownFieldRejected() {
        String message = rejected("NOPE", "EQ", "1").getMessage();
        assertTrue(message.contains(TABLE), "message names the table");
        assertFalse(message.contains("NOPE"), "message does not echo the field");
    }

    @ParameterizedTest(name = "operator {0} is rejected")
    @ValueSource(strings = {"OR", "LIKE"})
    void unknownOperatorRejected(String operator) {
        rejected("SALESORGANIZATION", operator, "0001");
    }

    @Test
    @DisplayName("a rejected filter is a validation failure")
    void rejectionIsValidationFailure() {
        assertTrue(rejected("NOPE", "EQ", "1").getMessage().startsWith("Record-count filter for table C_SALESORGANIZATIONDEX rejected: "));
    }

    @Test
    @DisplayName("a field without operator and value is rejected")
    void incompleteRejected() {
        rejected("SALESORGANIZATION", null, null);
    }

    @Test
    @DisplayName("no field, operator or value means no filter")
    void allNullIsNoFilter() {
        assertNull(RecordCountFilter.of(TABLE, FIELDS, null, null, null));
    }

    @Test
    @DisplayName("a value holding a control character is rejected")
    void controlCharacterRejected() {
        rejected("SALESORGANIZATION", "EQ", "00\n01");
    }

    @ParameterizedTest(name = "the constructor rejects the field {0}")
    @ValueSource(strings = {"1 = 1 OR COMPANYCODE", "SALESORGANIZATION = SALESORGANIZATION", "", " SALESORGANIZATION",
            "SALES'ORGANIZATION", "salesorganization", "/CWM/"})
    void constructorRejectsNonPlainField(String field) {
        assertThrows(BolRuntimeException.class, () -> new RecordCountFilter(field, RecordCountFilter.Operator.EQ, "x"));
    }

    @Test
    @DisplayName("the constructor rejects a condition as field without echoing it")
    void constructorRejectsConditionWithoutEcho() {
        BolRuntimeException e = assertThrows(BolRuntimeException.class,
                () -> new RecordCountFilter("1 = 1 OR COMPANYCODE", RecordCountFilter.Operator.EQ, "x"));
        assertFalse(e.getMessage().contains("OR COMPANYCODE"));
    }

    @Test
    @DisplayName("the constructor rejects a null field")
    void constructorRejectsNullField() {
        assertThrows(BolRuntimeException.class, () -> new RecordCountFilter(null, RecordCountFilter.Operator.EQ, "x"));
    }

    @Test
    @DisplayName("the constructor rejects a null operator")
    void constructorRejectsNullOperator() {
        assertThrows(BolRuntimeException.class, () -> new RecordCountFilter("SALESORGANIZATION", null, "x"));
    }

    @Test
    @DisplayName("the constructor rejects a null value")
    void constructorRejectsNullValue() {
        assertThrows(BolRuntimeException.class, () -> new RecordCountFilter("SALESORGANIZATION", RecordCountFilter.Operator.EQ, null));
    }

    @Test
    @DisplayName("the constructor rejects a value holding a control character")
    void constructorRejectsControlCharacter() {
        assertThrows(BolRuntimeException.class, () -> new RecordCountFilter("SALESORGANIZATION", RecordCountFilter.Operator.EQ, "00\n01"));
    }
}
