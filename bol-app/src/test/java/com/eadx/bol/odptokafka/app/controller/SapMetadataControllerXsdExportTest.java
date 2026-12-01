package com.eadx.bol.odptokafka.app.controller;

import com.eadx.bol.odptokafka.adapter.table.TableCatalog;
import com.eadx.bol.odptokafka.adapter.table.TableDefinition;
import com.eadx.bol.odptokafka.app.error.http.BolHttpException;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.HttpHeaders;
import org.springframework.http.MediaType;
import org.springframework.mock.web.MockHttpServletResponse;
import org.springframework.test.web.servlet.MvcResult;
import org.springframework.web.servlet.mvc.method.annotation.StreamingResponseBody;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.zip.ZipEntry;
import java.util.zip.ZipInputStream;

import static org.hamcrest.Matchers.containsString;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.asyncDispatch;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.content;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.header;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.request;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

/**
 * The XSD zip export of {@code SapMetadataController} ({@code GET /api/odp/views/xsd}), streamed in the response,
 * with the SAP boundary ({@code OdpViewXsd}) as a double.
 */
class SapMetadataControllerXsdExportTest extends RestSliceTest {

    private static final String SECOND_SAP_VIEW = "ZROUTE_SECOND$E";
    private static final String SECOND_XSD_ENTRY = "ZROUTE_SECOND__ZROUTE_SECOND$E.xsd";
    private static final String UTF8_TEXT = "<xs:schema><xs:documentation>Größe – Maß</xs:documentation></xs:schema>";

    @Autowired
    private SapMetadataController controller;

    @Autowired
    private TableCatalog catalog;

    @Test
    @DisplayName("AC4 the XSD zip is streamed and holds every view's XSD as before")
    void xsdZipIsStreamedWithEveryViewsXsd() throws Exception {
        when(odpViewXsd.fetchXsd(anyString())).thenAnswer(invocation ->
                new ByteArrayInputStream((invocation.getArgument(0, String.class) + "-xsd").getBytes(StandardCharsets.UTF_8)));

        MvcResult started = mvc.perform(authorized(get("/api/odp/views/xsd")))
                .andExpect(request().asyncStarted())
                .andReturn();
        MvcResult result = mvc.perform(asyncDispatch(started))
                .andExpect(status().isOk())
                .andExpect(header().string("Content-Disposition", "attachment; filename=xsd.zip"))
                .andReturn();

        Map<String, String> expected = new HashMap<>();
        for (TableDefinition definition : catalog.all()) {
            expected.put(definition.getTableName() + "__" + definition.getViewName() + ".xsd",
                    definition.getViewName() + "-xsd");
        }
        assertEquals(expected, zipEntries(result), "archive entries and their bytes");
    }

    @Test
    @DisplayName("the XSD archive carries each XSD as UTF-8 bytes whatever the platform charset")
    void xsdArchiveIsUtf8() throws Exception {
        when(odpViewXsd.fetchXsd(anyString()))
                .thenAnswer(invocation -> new ByteArrayInputStream(new byte[0]));
        when(odpViewXsd.fetchXsd(SECOND_SAP_VIEW))
                .thenAnswer(invocation -> new ByteArrayInputStream(UTF8_TEXT.getBytes(StandardCharsets.UTF_8)));

        MvcResult result = streamed();

        byte[] bytes = null;
        try (ZipInputStream zip = new ZipInputStream(new ByteArrayInputStream(result.getResponse().getContentAsByteArray()))) {
            for (ZipEntry entry = zip.getNextEntry(); entry != null; entry = zip.getNextEntry()) {
                if (SECOND_XSD_ENTRY.equals(entry.getName())) {
                    bytes = zip.readAllBytes();
                }
            }
        }
        assertNotNull(bytes, "archive entry " + SECOND_XSD_ENTRY);
        assertArrayEquals(UTF8_TEXT.getBytes(StandardCharsets.UTF_8), bytes, "bytes of archive entry " + SECOND_XSD_ENTRY);
    }

    @Test
    @DisplayName("a failed XSD read before any byte is committed fails the export with 502 naming the view")
    void failedXsdReadFailsTheExport() throws Exception {
        String firstView = catalog.all().get(0).getViewName();
        when(odpViewXsd.fetchXsd(anyString()))
                .thenAnswer(invocation -> new ByteArrayInputStream(new byte[0]));
        when(odpViewXsd.fetchXsd(firstView))
                .thenAnswer(invocation -> new FailingInputStream());

        MvcResult started = mvc.perform(authorized(get("/api/odp/views/xsd")))
                .andExpect(request().asyncStarted())
                .andReturn();
        mvc.perform(asyncDispatch(started))
                .andExpect(status().isBadGateway())
                .andExpect(jsonPath("$.message", containsString(firstView)));
    }

    @Test
    @DisplayName("a runtime failure at the first XSD read answers without zip headers")
    void runtimeFailureBeforeCommitDropsZipHeaders() throws Exception {
        String firstView = catalog.all().get(0).getViewName();
        when(odpViewXsd.fetchXsd(anyString()))
                .thenAnswer(invocation -> new ByteArrayInputStream(new byte[0]));
        when(odpViewXsd.fetchXsd(firstView))
                .thenThrow(new IllegalStateException("failure stated by the test"));

        MvcResult started = mvc.perform(authorized(get("/api/odp/views/xsd")))
                .andExpect(request().asyncStarted())
                .andReturn();
        mvc.perform(asyncDispatch(started))
                .andExpect(status().isInternalServerError())
                .andExpect(header().doesNotExist(HttpHeaders.CONTENT_DISPOSITION))
                .andExpect(content().contentTypeCompatibleWith(MediaType.APPLICATION_PROBLEM_JSON))
                .andExpect(jsonPath("$.message").value("Unexpected error"));
    }

    @Test
    @DisplayName("a client abort during the XSD zip is rethrown as the IOException, not as a 502 of a view")
    void clientAbortIsRethrownWithoutViewMessage() throws IOException {
        when(odpViewXsd.fetchXsd(anyString()))
                .thenAnswer(invocation -> new ByteArrayInputStream("x".getBytes(StandardCharsets.UTF_8)));
        IOException abort = new IOException("client abort stated by the test");

        StreamingResponseBody body = controller.getAllXsds(new MockHttpServletResponse()).getBody();
        assertNotNull(body, "streamed body of the XSD export");

        try (OutputStream abortedClient = new AbortingOutputStream(abort)) {
            IOException thrown = assertThrows(IOException.class, () -> body.writeTo(abortedClient));
            assertSame(abort, thrown, "client abort rethrown unchanged");
        }
    }

    @Test
    @DisplayName("a failed XSD read after earlier entries went out cuts the stream with the failure naming the view")
    void failedXsdReadMidStreamNamesTheView() throws Exception {
        when(odpViewXsd.fetchXsd(anyString()))
                .thenAnswer(invocation -> new ByteArrayInputStream(new byte[0]));
        List<TableDefinition> definitions = catalog.all();
        String lastView = definitions.get(definitions.size() - 1).getViewName();
        when(odpViewXsd.fetchXsd(lastView))
                .thenAnswer(invocation -> new FailingInputStream());

        MvcResult started = mvc.perform(authorized(get("/api/odp/views/xsd")))
                .andExpect(request().asyncStarted())
                .andReturn();

        Object outcome = started.getAsyncResult(10_000);
        BolHttpException failure = assertInstanceOf(BolHttpException.class, outcome, "async result of the cut stream");
        assertTrue(failure.getMessage().contains(lastView), "failure names the view: " + failure.getMessage());
    }

    @Test
    @DisplayName("the XSD export closes every fetched stream")
    void xsdExportClosesEveryFetchedStream() throws Exception {
        List<InputStream> answered = new ArrayList<>();
        AtomicInteger closed = new AtomicInteger();
        when(odpViewXsd.fetchXsd(anyString())).thenAnswer(invocation -> {
            InputStream stream = new ByteArrayInputStream(new byte[0]) {
                @Override
                public void close() throws IOException {
                    closed.incrementAndGet();
                    super.close();
                }
            };
            answered.add(stream);
            return stream;
        });

        streamed();

        assertEquals(answered.size(), closed.get(), "fetched XSD inputs closed");
    }

    /** Requests the XSD zip, asserts the answer is streamed and returns the dispatched 200 result. */
    private MvcResult streamed() throws Exception {
        MvcResult started = mvc.perform(authorized(get("/api/odp/views/xsd")))
                .andExpect(request().asyncStarted())
                .andReturn();
        return mvc.perform(asyncDispatch(started))
                .andExpect(status().isOk())
                .andReturn();
    }

    /** Reads every entry of the zip answer as entry name to UTF-8 text. */
    private static Map<String, String> zipEntries(MvcResult result) throws IOException {
        Map<String, String> entries = new HashMap<>();
        try (ZipInputStream zip = new ZipInputStream(new ByteArrayInputStream(result.getResponse().getContentAsByteArray()))) {
            for (ZipEntry entry = zip.getNextEntry(); entry != null; entry = zip.getNextEntry()) {
                entries.put(entry.getName(), new String(zip.readAllBytes(), StandardCharsets.UTF_8));
            }
        }
        return entries;
    }

    /** A client connection that is gone: every write fails with the given exception. */
    private static final class AbortingOutputStream extends OutputStream {
        private final IOException abort;

        AbortingOutputStream(IOException abort) {
            this.abort = abort;
        }

        @Override
        public void write(int b) throws IOException {
            throw abort;
        }

        @Override
        public void write(byte[] buffer, int offset, int length) throws IOException {
            throw abort;
        }
    }

    /** A fetched XSD whose every read fails. */
    private static final class FailingInputStream extends InputStream {
        @Override
        public int read() throws IOException {
            throw new IOException("read failure stated by the test");
        }

        @Override
        public int read(byte[] buffer, int offset, int length) throws IOException {
            throw new IOException("read failure stated by the test");
        }
    }
}
