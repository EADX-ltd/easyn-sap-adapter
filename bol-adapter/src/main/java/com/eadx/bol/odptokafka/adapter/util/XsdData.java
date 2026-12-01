package com.eadx.bol.odptokafka.adapter.util;

/**
 * The XSD of one SAP view: the table it belongs to, the view's name and the schema text, which is null when only
 * the names were read from a file name.
 *
 * @param tableName  the SAP table name
 * @param viewName   the name of the CDS view
 * @param xsdContent the XSD text, or null
 */
public record XsdData(String tableName, String viewName, String xsdContent) {
}
