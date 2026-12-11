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
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;

import com.google.protobuf.ByteString;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.io.TempDir;

import org.apache.tika.grpc.v2.Document;
import org.apache.tika.grpc.v2.ParseBytesRequest;
import org.apache.tika.grpc.v2.ParseStatus;

/**
 * Runs every example against a real tika-grpc server with a forked worker, so the examples
 * in the README keep working as the service changes.
 */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class ExamplesTest {

    private ExampleServer server;

    @BeforeAll
    void start(@TempDir Path workDir) throws Exception {
        server = ExampleServer.start(workDir);
    }

    @AfterAll
    void stop() throws Exception {
        if (server != null) {
            server.close();
        }
    }

    @Test
    void fetchAndParseReturnsTypedDublinCore() {
        Document document = FetchAndParseExample.fetchAndParse(server.channel,
                ExampleServer.FETCHER_ID, "report.html");

        assertEquals(ParseStatus.Status.STATUS_SUCCESS, document.getStatus().getStatus());
        assertEquals("report.html", document.getId());
        assertTrue(document.getContentType().startsWith("text/html"), document.getContentType());
        assertEquals("Quarterly Report", document.getMetadata().getTitle());
        assertEquals(List.of("Jane Doe"), document.getMetadata().getAuthorsList());
        assertTrue(Documents.usable(document));

        String described = Documents.describe(document);
        assertTrue(described.contains("title:        Quarterly Report"), described);
        assertTrue(described.contains("authors:      Jane Doe"), described);
    }

    @Test
    void datesArriveAsTimestamps() {
        Document document = FetchAndParseExample.fetchAndParse(server.channel,
                ExampleServer.FETCHER_ID, "memo.rtf");

        assertEquals("Memo", document.getMetadata().getTitle());
        assertEquals(List.of("John Smith"), document.getMetadata().getAuthorsList());
        assertTrue(document.getMetadata().hasCreated(), Documents.describe(document));
        Instant created = Documents.toInstant(document.getMetadata().getCreated());
        assertTrue(created.toString().startsWith("2024-03-14"), created.toString());
    }

    @Test
    void typedExtraValuesNeedNoParsing() {
        Document document = FetchAndParseExample.fetchAndParse(server.channel,
                ExampleServer.FETCHER_ID, "report.html");

        // tk:embedded-depth is declared an integer in tika-core: it arrives as one
        assertEquals(0L, Documents.integer(document, "tk:embedded-depth").orElseThrow());
        // and every value can still be read as text
        assertEquals(List.of("0"), Documents.asStrings(document, "tk:embedded-depth"));
        assertTrue(Documents.extra(document, "no:such-key").isEmpty());
    }

    @Test
    void mainPrintsTheDocument() throws Exception {
        String printed = captureStdout(() -> FetchAndParseExample.main(new String[]{
                "localhost:" + server.channel.authority().split(":")[1],
                ExampleServer.FETCHER_ID, "notes.txt"}));
        assertTrue(printed.contains("status:       STATUS_SUCCESS"), printed);
        assertTrue(printed.contains("content type: text/plain"), printed);
    }

    @Test
    void bidiStreamAnswersEveryKeyInOrderAndKeepsGoingPastAFailure() throws Exception {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        List<String> keys = List.of("report.html", "missing.txt", "memo.rtf", "notes.txt");

        Map<String, Document> documents = BidiStreamingExample.parseAll(server.channel,
                ExampleServer.FETCHER_ID, keys,
                new PrintStream(bytes, true, StandardCharsets.UTF_8));

        assertEquals(keys, new ArrayList<>(documents.keySet()));
        assertEquals(ParseStatus.Status.STATUS_FAILED,
                documents.get("missing.txt").getStatus().getStatus());
        assertFalse(documents.get("missing.txt").getStatus().getErrorsList().isEmpty(),
                "a failed Document says why");
        assertEquals("Memo", documents.get("memo.rtf").getMetadata().getTitle());
        assertEquals(keys.size(), bytes.toString(StandardCharsets.UTF_8).lines().count());
    }

    @Test
    void retryingClientDoesNotRetryAWrongRequest() throws Exception {
        List<Duration> sleeps = new ArrayList<>();

        RetryingClientExample.Outcome outcome = RetryingClientExample.fetchAndParse(
                server.channel, "no-such-fetcher", "report.html", 5, Duration.ofMillis(1),
                sleeps::add);

        assertNull(outcome.document());
        assertEquals(Status.Code.NOT_FOUND, outcome.status().getCode());
        assertEquals(1, outcome.attempts());
        assertEquals(List.of(), sleeps);
    }

    @Test
    void retryingClientDoesNotRetryABrokenDocument() throws Exception {
        List<Duration> sleeps = new ArrayList<>();

        RetryingClientExample.Outcome outcome = RetryingClientExample.fetchAndParse(
                server.channel, ExampleServer.FETCHER_ID, "missing.txt", 5,
                Duration.ofMillis(1), sleeps::add);

        assertEquals(ParseStatus.Status.STATUS_FAILED,
                outcome.document().getStatus().getStatus());
        assertFalse(outcome.accepted());
        assertEquals(1, outcome.attempts());
        assertEquals(List.of(), sleeps);
    }

    @Test
    void parseBytesNeedsNoFetcher() throws Exception {
        byte[] html = Files.readAllBytes(server.docs.resolve("report.html"));

        Document document = ParseBytesExample.parseBytes(server.channel,
                ParseBytesRequest.newBuilder()
                        .setCorrelationId("upload-17")
                        .setContent(ByteString.copyFrom(html))
                        .setResourceName("report.html")
                        .build());

        assertEquals(ParseStatus.Status.STATUS_SUCCESS, document.getStatus().getStatus());
        assertEquals("upload-17", document.getId());
        assertEquals("Quarterly Report", document.getMetadata().getTitle());
        assertEquals("report.html", document.getOrigin().getFilename());
        assertEquals(html.length, document.getOrigin().getByteSize());
        // origin.sha256 is always the lowercase hex SHA-256 of the bytes sent
        assertEquals(HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(html)),
                document.getOrigin().getSha256());
        assertFalse(document.getOrigin().getTruncated());
    }

    @Test
    void parseBytesAndFetchAndParseAgreeOnTheDocument() throws Exception {
        for (String name : List.of("report.html", "memo.rtf")) {
            Document fetched = FetchAndParseExample.fetchAndParse(server.channel,
                    ExampleServer.FETCHER_ID, name);
            Document sent = ParseBytesExample.parseBytes(server.channel,
                    ParseBytesRequest.newBuilder()
                            .setContent(ByteString.copyFrom(
                                    Files.readAllBytes(server.docs.resolve(name))))
                            .setResourceName(name)
                            .build());

            assertEquals(fetched.getStatus().getStatus(), sent.getStatus().getStatus(), name);
            assertEquals(fetched.getContentType(), sent.getContentType(), name);
            assertEquals(fetched.getOrigin().getParser(), sent.getOrigin().getParser(), name);
            assertEquals(fetched.getMetadata(), sent.getMetadata(), name);
        }
    }

    @Test
    void crawledPageCutAtTheLimitComesBackPartial() throws Exception {
        byte[] page = Files.readAllBytes(server.docs.resolve("report.html"));

        ParseBytesRequest request = ParseBytesExample.crawledPage("http://example.com/q3",
                "https://example.com/reports/q3.html", page, 60);
        Document document = ParseBytesExample.parseBytes(server.channel, request);

        assertTrue(request.getTruncated());
        assertEquals(60, request.getContent().size());
        // the cut HTML still parses, but the server will not call it a success
        assertEquals(ParseStatus.Status.STATUS_PARTIAL, document.getStatus().getStatus());
        assertTrue(document.getStatus().getErrorsList().stream()
                .anyMatch(e -> e.contains("truncated")), document.getStatus().toString());
        assertEquals("Quarterly Report", document.getMetadata().getTitle());
        assertEquals("http://example.com/q3", document.getId());
        assertEquals("http://example.com/q3", document.getOrigin().getSourceUri());
        assertEquals("https://example.com/reports/q3.html",
                document.getOrigin().getEffectiveUri());
        assertEquals("q3.html", document.getOrigin().getFilename());
        assertTrue(document.getOrigin().getTruncated());
        assertTrue(Documents.usable(document));

        ParseBytesRequest whole = ParseBytesExample.crawledPage("http://example.com/q3",
                "https://example.com/reports/q3.html", page, page.length);
        assertFalse(whole.getTruncated());
        assertEquals(ParseStatus.Status.STATUS_SUCCESS,
                ParseBytesExample.parseBytes(server.channel, whole).getStatus().getStatus());
    }

    @Test
    void parseBytesRefusesMissingOrOversizedContent() {
        StatusRuntimeException empty = assertThrows(StatusRuntimeException.class,
                () -> ParseBytesExample.parseBytes(server.channel,
                        ParseBytesRequest.newBuilder().setResourceName("x.txt").build()));
        assertEquals(Status.Code.INVALID_ARGUMENT, empty.getStatus().getCode());

        StatusRuntimeException tooBig = assertThrows(StatusRuntimeException.class,
                () -> ParseBytesExample.parseBytes(server.channel,
                        ParseBytesRequest.newBuilder()
                                .setContent(ByteString.copyFrom(
                                        new byte[ExampleServer.PARSE_BYTES_LIMIT + 1]))
                                .build()));
        // the same code as a busy server, but without a RetryInfo: do not retry
        assertEquals(Status.Code.RESOURCE_EXHAUSTED, tooBig.getStatus().getCode());
        assertTrue(tooBig.getStatus().getDescription().contains("limit"),
                tooBig.getStatus().getDescription());
        assertTrue(RetryPolicy.retryDelay(tooBig).isEmpty());
        assertEquals(RetryPolicy.Decision.GIVE_UP, RetryPolicy.decide(tooBig));
    }

    @Test
    void parseBytesMainPrintsTheDocument() throws Exception {
        String printed = captureStdout(() -> ParseBytesExample.main(new String[]{
                "localhost:" + server.channel.authority().split(":")[1],
                server.docs.resolve("memo.rtf").toString(), "file:///shared/memo.rtf"}));
        assertTrue(printed.contains("id:           memo.rtf"), printed);
        assertTrue(printed.contains("title:        Memo"), printed);
    }

    @Test
    void fileNameIsTheLastPathSegment() {
        assertEquals("q3.html", ParseBytesExample.fileName("https://example.com/r/q3.html?x=1"));
        assertEquals("", ParseBytesExample.fileName("https://example.com/"));
        assertEquals("", ParseBytesExample.fileName("https://example.com"));
    }

    interface ThrowingRunnable {
        void run() throws Exception;
    }

    static synchronized String captureStdout(ThrowingRunnable body) throws Exception {
        PrintStream original = System.out;
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        System.setOut(new PrintStream(bytes, true, StandardCharsets.UTF_8));
        try {
            body.run();
        } finally {
            System.setOut(original);
        }
        return bytes.toString(StandardCharsets.UTF_8);
    }
}
