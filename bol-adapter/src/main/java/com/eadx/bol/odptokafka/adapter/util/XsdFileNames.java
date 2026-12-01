package com.eadx.bol.odptokafka.adapter.util;

/**
 * Builds and parses the file name under which a view's XSD is stored: {@code <TABLE>__<VIEW>.xsd}.
 */
public final class XsdFileNames {

    private static final String XSD_FILE_SEPARATOR = "__";
    private static final String XSD_EXTENSION = ".xsd";

    private XsdFileNames() {
    }

    /**
     * Returns the XSD file name for the table and view of {@code xsdData}.
     *
     * @param xsdData the table and view names; the XSD content is not used
     * @return {@code <tableName>__<viewName>.xsd}
     */
    public static String generateXsdFileName(XsdData xsdData) {
        return xsdData.tableName() + XSD_FILE_SEPARATOR + xsdData.viewName() + XSD_EXTENSION;
    }

    /**
     * Reads the table and view names back from an XSD file name made by {@link #generateXsdFileName(XsdData)}.
     *
     * @param xsdFileName the file name, with its {@code .xsd} extension
     * @return the table and view names, with null XSD content
     */
    public static XsdData parseXsdFileName(String xsdFileName) {
        String[] tokens = xsdFileName.replace(XSD_EXTENSION, "").split(XSD_FILE_SEPARATOR);
        String tableName = tokens[0];
        String viewName = tokens[1];

        return new XsdData(tableName, viewName, null);
    }
}
