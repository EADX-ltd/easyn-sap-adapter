package com.eadx.bol.odptokafka.app.testtables;

/**
 * Test-only row of a table whose key has two String parts, {@code first} then {@code second}: the shape the sample
 * table (one key field) does not have.
 *
 * @param first  the first key part
 * @param second the second key part
 */
public record TwoPartKeyRow(String first, String second) {
}
