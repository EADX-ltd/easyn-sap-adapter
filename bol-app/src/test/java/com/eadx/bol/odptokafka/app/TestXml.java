package com.eadx.bol.odptokafka.app;

import javax.xml.parsers.DocumentBuilder;
import javax.xml.parsers.DocumentBuilderFactory;
import javax.xml.parsers.ParserConfigurationException;

/**
 * The one XML parser factory of the {@code bol-app} tests: namespace-aware and refusing any DOCTYPE, so no
 * external entity is resolved; the same settings as the {@code bol-adapter} XSD parser.
 */
public final class TestXml {

    private TestXml() {
    }

    /**
     * A new namespace-aware parser that rejects a document carrying a DOCTYPE.
     *
     * @return a fresh document builder
     * @throws IllegalStateException when the JDK parser does not support the DOCTYPE feature
     */
    public static DocumentBuilder documentBuilder() {
        try {
            DocumentBuilderFactory factory = DocumentBuilderFactory.newInstance();
            factory.setNamespaceAware(true);
            factory.setFeature("http://apache.org/xml/features/disallow-doctype-decl", true);
            return factory.newDocumentBuilder();
        } catch (ParserConfigurationException e) {
            throw new IllegalStateException("XML parser cannot be configured", e);
        }
    }
}
