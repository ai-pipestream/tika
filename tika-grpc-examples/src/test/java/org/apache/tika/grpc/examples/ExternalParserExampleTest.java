/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.tika.grpc.examples;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.List;
import java.util.Locale;
import java.util.ServiceLoader;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.protobuf.ByteString;
import io.grpc.Server;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.MethodOrderer;
import org.junit.jupiter.api.Order;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.TestMethodOrder;
import org.junit.jupiter.api.io.TempDir;

import org.apache.tika.grpc.adapter.ExternalParserAdapter;
import org.apache.tika.grpc.examples.adapter.OutlineAdapter;
import org.apache.tika.grpc.examples.adapter.OutlineServer;
import org.apache.tika.grpc.v2.Document;
import org.apache.tika.grpc.v2.EmbeddedDocument;
import org.apache.tika.grpc.v2.ExtensionResult;
import org.apache.tika.grpc.v2.ParseBytesRequest;
import org.apache.tika.grpc.v2.ParseStatus;

/**
 * The adapter example end to end: {@link OutlineServer} runs as the external parser,
 * {@link OutlineAdapter} is found on the class path by its service file, and a ParseBytes
 * call through a real tika-grpc server returns Tika's Document with the outline folded in.
 */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
class ExternalParserExampleTest {

    private static final int MAX_SECTIONS = 3;

    private static final String THREE_SECTIONS = """
            # Introduction
            Tika reads many formats.
            # Design
            Adapters map typed replies.
            They never change Tika's own fields.
            # Status
            Experimental.
            """;

    private Server outline;
    private ExampleServer server;

    @BeforeAll
    void start(@TempDir Path workDir) throws Exception {
        outline = OutlineServer.start(0);
        server = ExampleServer.start(workDir, String.format(Locale.ROOT, """
                [{ "producerId": "outline", "target": "localhost:%d", "plaintext": true,
                   "options": { "maxSections": %d } }]
                """, outline.getPort(), MAX_SECTIONS));
    }

    @AfterAll
    void stop() throws Exception {
        if (server != null) {
            server.close();
        }
        if (outline != null) {
            OutlineServer.stop(outline);
        }
    }

    private Document parse(String name, String text) {
        return ParseBytesExample.parseBytes(server.channel, ParseBytesRequest.newBuilder()
                .setContent(ByteString.copyFrom(text, StandardCharsets.UTF_8))
                .setResourceName(name)
                .build());
    }

    @Test
    @Order(1)
    void theOutlineIsFoldedIntoTikasDocument() {
        Document document = parse("notes.txt", THREE_SECTIONS);

        // Tika's own parse is untouched
        assertEquals(ParseStatus.Status.STATUS_SUCCESS, document.getStatus().getStatus());
        assertTrue(document.getContentType().startsWith("text/plain"),
                document.getContentType());
        assertEquals("org.apache.tika.parser.csv.TextAndCSVParser",
                document.getOrigin().getParser());

        ExtensionResult slot = Documents.extension(document, OutlineAdapter.PRODUCER_ID)
                .orElseThrow();
        assertEquals(ExtensionResult.Status.STATUS_OK, slot.getStatus(), slot.toString());
        assertEquals(3, slot.getEmbeddedReported());
        assertEquals(3, slot.getEmbeddedKept());
        assertTrue(Documents.childrenComplete(document, OutlineAdapter.PRODUCER_ID));

        // parent keys under the adapter's prefix, typed by the Properties it declares
        assertEquals(3L, Documents.integer(document, "outline:sections").orElseThrow());
        assertEquals(15L, Documents.integer(document, "outline:words").orElseThrow());

        List<EmbeddedDocument> sections = Documents.embedded(document,
                OutlineAdapter.PRODUCER_ID);
        assertEquals(List.of("/section-1", "/section-2", "/section-3"),
                sections.stream().map(EmbeddedDocument::getPath).toList());
        assertEquals(List.of("Introduction", "Design", "Status"),
                sections.stream().map(s -> s.getMetadata().getTitle()).toList());
        EmbeddedDocument design = sections.get(1);
        assertEquals(ParseStatus.Status.STATUS_SUCCESS, design.getStatus());
        assertEquals(List.of("10"), design.getExtraList().stream()
                .filter(f -> f.getKey().equals("outline:words"))
                .map(f -> String.valueOf(f.getValue().getIntegers().getValues(0)))
                .toList());

        String described = Documents.describe(document);
        assertTrue(described.contains("extension:    outline STATUS_OK, kept 3 of 3 children"),
                described);
        assertTrue(described.contains("embedded:     outline /section-2 \"Design\""), described);
    }

    @Test
    @Order(2)
    void aParserThatStopsEarlyIsPartialAndSaysSo() {
        Document document = parse("long.txt",
                THREE_SECTIONS + "# Four\nmore\n# Five\nmore still\n");

        assertEquals(ParseStatus.Status.STATUS_SUCCESS, document.getStatus().getStatus(),
                "an external parser never changes Tika's own status");
        ExtensionResult slot = Documents.extension(document, OutlineAdapter.PRODUCER_ID)
                .orElseThrow();
        assertEquals(ExtensionResult.Status.STATUS_PARTIAL, slot.getStatus(), slot.toString());
        assertTrue(slot.getWarnings(0).contains("maxSections=" + MAX_SECTIONS),
                slot.getWarningsList().toString());
        assertEquals(MAX_SECTIONS, Documents.embedded(document, "outline").size());
        assertFalse(Documents.childrenComplete(document, OutlineAdapter.PRODUCER_ID));
        // the count is only written when the parser read to the end
        assertTrue(Documents.extra(document, "outline:sections").isEmpty());
    }

    @Test
    @Order(3)
    void otherTypesAndFetchAndParseNeverReachTheAdapter() {
        Document html = parse("page.html", "<html><head><title>T</title></head>"
                + "<body># Not a heading</body></html>");
        assertEquals(List.of(), html.getExtensionsList());
        assertEquals(List.of(), html.getEmbeddedList());

        Document fetched = FetchAndParseExample.fetchAndParse(server.channel,
                ExampleServer.FETCHER_ID, "notes.txt");
        assertEquals(ParseStatus.Status.STATUS_SUCCESS, fetched.getStatus().getStatus());
        assertEquals(List.of(), fetched.getExtensionsList());
    }

    @Test
    @Order(4)
    void theAdapterIsFoundByItsServiceFileAndChecksItsOptions() throws Exception {
        assertTrue(ServiceLoader.load(ExternalParserAdapter.class).stream()
                .anyMatch(p -> p.type() == OutlineAdapter.class));

        OutlineAdapter adapter = new OutlineAdapter();
        ObjectMapper json = new ObjectMapper();
        adapter.validateOptions(json.readTree("{}"));
        adapter.validateOptions(json.readTree("{\"maxSections\": 5}"));
        assertThrows(IllegalArgumentException.class,
                () -> adapter.validateOptions(json.readTree("{\"maxSections\": 0}")));
        assertThrows(IllegalArgumentException.class,
                () -> adapter.validateOptions(json.readTree("{\"depth\": 2}")));
    }

    /** Last: it stops the external parser. */
    @Test
    @Order(Integer.MAX_VALUE)
    void aParserThatIsDownLeavesTikasDocumentIntact() throws Exception {
        OutlineServer.stop(outline);

        Document document = parse("notes.txt", THREE_SECTIONS);

        assertEquals(ParseStatus.Status.STATUS_SUCCESS, document.getStatus().getStatus());
        assertTrue(document.getContentType().startsWith("text/plain"));
        ExtensionResult slot = Documents.extension(document, OutlineAdapter.PRODUCER_ID)
                .orElseThrow();
        assertEquals(ExtensionResult.Status.STATUS_FAILED, slot.getStatus());
        assertEquals(1, slot.getWarningsCount(), "a failed slot says why in one line");
        assertEquals(List.of(), document.getEmbeddedList());
        assertTrue(Documents.extra(document, "outline:words").isEmpty());
        assertFalse(Documents.childrenComplete(document, OutlineAdapter.PRODUCER_ID));
    }
}
