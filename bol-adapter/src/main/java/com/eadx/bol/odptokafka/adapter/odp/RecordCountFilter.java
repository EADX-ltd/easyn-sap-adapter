package com.eadx.bol.odptokafka.adapter.odp;

import com.eadx.bol.odptokafka.common.exception.BolValidationException;

import java.util.Arrays;
import java.util.Locale;
import java.util.Set;
import java.util.regex.Pattern;

/**
 * One condition of the record count of {@code ZGET_TABLE_RECORDS}: a field of the table, an operator of a closed
 * list and a value. Every construction checks that the field is a plain SAP field name (an optional
 * {@code /namespace/} prefix, then upper-case letters, digits and underscores), that the operator and the value are
 * present and that the value holds no control character, so a free-form string never reaches {@code IV_CONDITION};
 * {@link #of} additionally checks the field against the table's fields.
 *
 * @param field    the table's field, upper-case
 * @param operator the comparison
 * @param value    the value, rendered as one character literal
 */
public record RecordCountFilter(String field, Operator operator, String value) {

    private static final Pattern PLAIN_FIELD = Pattern.compile("(/[A-Z0-9_]+/)?[A-Z_][A-Z0-9_]*");

    /**
     * Validates the three parts and rejects a filter that could not be rendered safely; every construction, including
     * the one in {@link #of}, passes here. Unlike {@link #of}, it does not trim, upper-case or check the field against
     * a table.
     *
     * @throws BolValidationException when the field is not a plain SAP field name, the operator or the value is
     *                                missing, or the value holds a control character; the message never echoes the input
     */
    public RecordCountFilter {
        if (field == null || !PLAIN_FIELD.matcher(field).matches()) {
            throw reject("the field is not a plain SAP field name");
        }
        if (operator == null || value == null) {
            throw reject("operator and value are required");
        }
        if (value.chars().anyMatch(c -> c < 0x20)) {
            throw reject("the value must not hold a control character");
        }
    }

    /** The comparisons a record-count filter may use, given by name. */
    public enum Operator {
        EQ("="), NE("<>"), LT("<"), LE("<="), GT(">"), GE(">=");

        private final String symbol;

        Operator(String symbol) {
            this.symbol = symbol;
        }

        /**
         * The Open SQL comparison operator this constant renders as.
         *
         * @return {@code =}, {@code <>}, {@code <}, {@code <=}, {@code >} or {@code >=}
         */
        public String symbol() {
            return symbol;
        }
    }

    /**
     * Validates a filter against the fields of a table.
     *
     * @param table       the table, named in error messages
     * @param tableFields the table's field names, upper-case
     * @param field       the field to filter on; trimmed and upper-cased before it is matched against
     *                    {@code tableFields}. {@code null} together with {@code operator} and {@code value} means no
     *                    filter
     * @param operator    the name of an {@link Operator} constant, such as {@code EQ}; trimmed and upper-cased
     * @param value       the value compared with, taken as given (not trimmed); quotes are doubled only when
     *                    {@link #toCondition()} renders it
     * @return {@code null} when field, operator and value are all {@code null}; otherwise the validated filter
     * @throws BolValidationException when a part is missing, the field is not one of the table's fields, the
     *                                operator is not in {@link Operator} or the value holds a control character; the
     *                                message never echoes the input
     */
    public static RecordCountFilter of(String table, Set<String> tableFields, String field, String operator, String value) {
        if (field == null && operator == null && value == null) {
            return null;
        }
        if (field == null || operator == null || value == null) {
            throw reject(table, "field, operator and value are all required");
        }
        String normalisedField = field.trim().toUpperCase(Locale.ROOT);
        if (!tableFields.contains(normalisedField)) {
            throw reject(table, "the field is not one of the table's fields");
        }
        String normalisedOperator = operator.trim().toUpperCase(Locale.ROOT);
        Operator op = Arrays.stream(Operator.values())
                .filter(candidate -> candidate.name().equals(normalisedOperator))
                .findFirst()
                .orElseThrow(() -> reject(table, "the operator must be one of " + Arrays.toString(Operator.values())));
        if (value.chars().anyMatch(c -> c < 0x20)) {
            throw reject(table, "the value must not hold a control character");
        }
        return new RecordCountFilter(normalisedField, op, value);
    }

    /** The Open SQL condition {@code FIELD OP 'value'}, each quote of the value doubled. */
    public String toCondition() {
        return field + " " + operator.symbol() + " '" + value.replace("'", "''") + "'";
    }

    private static BolValidationException reject(String rule) {
        return new BolValidationException("Record-count filter rejected: " + rule);
    }

    private static BolValidationException reject(String table, String rule) {
        return new BolValidationException("Record-count filter for table " + table + " rejected: " + rule);
    }
}
