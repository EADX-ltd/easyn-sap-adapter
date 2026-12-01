package com.eadx.bol.odptokafka.app;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.w3c.dom.Document;
import org.xml.sax.InputSource;
import org.xml.sax.SAXParseException;

import javax.xml.XMLConstants;
import java.io.StringReader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** The hardened XML factory of the {@code bol-app} tests refuses a DOCTYPE and parses plain documents namespace-aware. */
class TestXmlTest {

    @Test
    @DisplayName("a document with a DOCTYPE and an external entity fails to parse")
    void refusesDoctypeWithExternalEntity(@TempDir Path dir) throws Exception {
        Path entity = Files.writeString(dir.resolve("entity.txt"), "x", StandardCharsets.UTF_8);
        String doc = "<?xml version=\"1.0\"?><!DOCTYPE r [<!ENTITY ext SYSTEM \"" + entity.toUri()
                + "\">]><r>&ext;</r>";

        SAXParseException e = assertThrows(SAXParseException.class,
                () -> TestXml.documentBuilder().parse(new InputSource(new StringReader(doc))));

        assertTrue(e.getMessage().contains("DOCTYPE"), "the parser names the refused DOCTYPE");
    }

    @Test
    @DisplayName("a plain document parses namespace-aware")
    void parsesPlainDocumentNamespaceAware() throws Exception {
        String doc = "<xs:schema xmlns:xs=\"http://www.w3.org/2001/XMLSchema\"><xs:element name=\"A\"/></xs:schema>";

        Document parsed = TestXml.documentBuilder().parse(new InputSource(new StringReader(doc)));

        assertEquals(1, parsed.getElementsByTagNameNS(XMLConstants.W3C_XML_SCHEMA_NS_URI, "element").getLength());
    }
}
