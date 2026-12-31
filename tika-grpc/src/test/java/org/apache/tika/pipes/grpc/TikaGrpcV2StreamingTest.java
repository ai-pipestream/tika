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
package org.apache.tika.pipes.grpc;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.BufferedOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.security.MessageDigest;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.google.protobuf.ByteString;
import io.grpc.Grpc;
import io.grpc.InsecureServerCredentials;
import io.grpc.ManagedChannel;
import io.grpc.Server;
import io.grpc.Status;
import io.grpc.netty.shaded.io.grpc.netty.NettyChannelBuilder;
import io.grpc.stub.ClientCallStreamObserver;
import io.grpc.stub.ClientResponseObserver;
import io.grpc.stub.StreamObserver;
import org.eclipse.jetty.server.ServerConnector;
import org.eclipse.jetty.server.handler.ResourceHandler;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import org.apache.tika.grpc.v2.Document;
import org.apache.tika.grpc.v2.EmbeddedDocument;
import org.apache.tika.grpc.v2.FetchAndParseRequest;
import org.apache.tika.grpc.v2.FetchAndParseStreamRequest;
import org.apache.tika.grpc.v2.FetchAndParseStreamResponse;
import org.apache.tika.grpc.v2.ParseBytesHeader;
import org.apache.tika.grpc.v2.ParseBytesStreamRequest;
import org.apache.tika.grpc.v2.ParseBytesStreamResponse;
import org.apache.tika.grpc.v2.ParseStatus;
import org.apache.tika.grpc.v2.TikaV2ServiceGrpc;
import org.apache.tika.serialization.config.JsonConfigHelper;

/**
 * FetchAndParseStream and ParseBytesStream send a WARC's records as the parse reaches them,
 * at the pace the client reads, over a real HTTP/2 connection.
 */
public class TikaGrpcV2StreamingTest {

    private static final int RECORDS = 3000;
    private static final int NUM_CLIENTS = 2;
    private static final long STALL_MILLIS = 1000;
    private static final long MAX_CONTENT_BYTES = 16L * 1024 * 1024;
    private static final String FETCHER = "nick1.is.cool.super-fs";
    private static final String HTTP_STREAM_FETCHER = "http-stream";
    private static final String WARC_NAME = "generated.warc";
    private static final Set<String> VOLATILE = Set.of("tk:parse-time-millis", "fs:accessed");

    @TempDir
    static Path tempDir;

    private static Path warc;
    private static TikaGrpcServerImpl impl;
    private static Server server;
    private static ManagedChannel channel;
    private static org.eclipse.jetty.server.Server web;
    private static String warcUrl;

    @BeforeAll
    static void start() throws Exception {
        Path files = Files.createDirectories(tempDir.resolve("files"));
        warc = writeWarc(files.resolve(WARC_NAME), RECORDS);
        web = new org.eclipse.jetty.server.Server(0);
        ResourceHandler resources = new ResourceHandler();
        resources.setBaseResourceAsString(files.toAbsolutePath().toString());
        web.setHandler(resources);
        web.start();
        warcUrl = "http://127.0.0.1:"
                + ((ServerConnector) web.getConnectors()[0]).getLocalPort() + "/" + WARC_NAME;
        Map<String, Object> replacements = new HashMap<>();
        replacements.put("JAVA_PATH", Paths.get(System.getProperty("java.home"), "bin", "java"));
        replacements.put("FETCHER_BASE_PATH", files.toAbsolutePath());
        replacements.put("PLUGIN_ROOTS", Paths.get("target").toAbsolutePath().resolve("plugins"));
        Path config = tempDir.resolve("tika-config-streaming.json");
        JsonConfigHelper.writeConfigFromResource("/tika-pipes-test-config.json",
                TikaGrpcV2StreamingTest.class, replacements, config);
        ObjectMapper mapper = new ObjectMapper();
        ObjectNode root = (ObjectNode) mapper.readTree(config.toFile());
        root.putObject("grpc")
                .put("streamStallTimeoutMillis", STALL_MILLIS)
                .put("parseBytesMaxContentBytes", MAX_CONTENT_BYTES);
        ((ObjectNode) root.get("fetchers")).putObject(HTTP_STREAM_FETCHER)
                .putObject("http-stream-fetcher");
        mapper.writeValue(config.toFile(), root);

        impl = new TikaGrpcServerImpl(config.toAbsolutePath().toString());
        server = Grpc.newServerBuilderForPort(0, InsecureServerCredentials.create())
                .addService(impl)
                .addService(new TikaGrpcV2ServerImpl(impl))
                .build()
                .start();
        channel = NettyChannelBuilder.forAddress("localhost", server.getPort())
                .usePlaintext()
                // A small window, so a client that stops reading stops the server soon.
                .flowControlWindow(64 * 1024)
                // The unary reply holds every record in one message.
                .maxInboundMessageSize(64 * 1024 * 1024)
                .build();
    }

    @AfterAll
    static void stop() throws Exception {
        if (channel != null) {
            channel.shutdownNow();
            channel.awaitTermination(10, TimeUnit.SECONDS);
        }
        if (server != null) {
            server.shutdownNow();
            server.awaitTermination(10, TimeUnit.SECONDS);
        }
        if (impl != null) {
            impl.postShutdown();
        }
        if (web != null) {
            web.stop();
        }
    }

    /** Every test leaves the workers free and the spool empty. */
    @AfterEach
    void idle() throws Exception {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(60);
        while (impl.parseSlots.availablePermits() < NUM_CLIENTS
                || impl.parseBytesAdmission.availablePermits() < impl.parseBytesMaxConcurrent
                || !spoolFiles().isEmpty()) {
            assertTrue(System.nanoTime() < deadline, "still busy: free workers "
                    + impl.parseSlots.availablePermits() + ", spool " + spoolFiles());
            Thread.sleep(20);
        }
    }

    @Test
    void recordsReachTheClientWhileTheParseRuns() throws Exception {
        Reader<FetchAndParseStreamRequest, FetchAndParseStreamResponse> reader =
                new Reader<>(Integer.MAX_VALUE, 0);
        int[] freeWorkersAtFirstRecord = {-1};
        reader.onFirst = () -> freeWorkersAtFirstRecord[0] = impl.parseSlots.availablePermits();
        TikaV2ServiceGrpc.newStub(channel).fetchAndParseStream(fetch(), reader);
        reader.await();

        // The first record came while the parse still held its worker.
        assertEquals(NUM_CLIENTS - 1, freeWorkersAtFirstRecord[0]);
        List<FetchAndParseStreamResponse> parts = reader.received;
        assertEquals(RECORDS + 1, parts.size());
        for (int i = 0; i < RECORDS; i++) {
            FetchAndParseStreamResponse part = parts.get(i);
            assertTrue(part.hasEmbedded(), "part " + i);
            assertEquals(WARC_NAME, part.getFetchKey());
            // in file order
            assertEquals("Page " + i, part.getEmbedded().getMetadata().getTitle());
            assertEquals(ParseStatus.Status.STATUS_SUCCESS,
                    part.getEmbedded().getStatus().getStatus());
        }
        Document document = parts.get(RECORDS).getDocument();
        assertEquals(WARC_NAME, parts.get(RECORDS).getFetchKey());
        assertEquals(ParseStatus.Status.STATUS_SUCCESS, document.getStatus().getStatus(),
                document.getStatus().toString());
        assertEquals("application/warc", document.getContentType());
        assertEquals(0, document.getEmbeddedCount());
    }

    @Test
    void theStreamCarriesWhatTheUnaryReplyCarries() throws Exception {
        Document unary = TikaV2ServiceGrpc.newBlockingStub(channel)
                .fetchAndParse(FetchAndParseRequest.newBuilder()
                        .setFetcherId(FETCHER).setFetchKey(WARC_NAME).build())
                .getDocument();
        Reader<FetchAndParseStreamRequest, FetchAndParseStreamResponse> reader =
                new Reader<>(Integer.MAX_VALUE, 0);
        TikaV2ServiceGrpc.newStub(channel).fetchAndParseStream(fetch(), reader);
        reader.await();

        assertEquals(RECORDS, unary.getEmbeddedCount());
        List<FetchAndParseStreamResponse> parts = reader.received;
        for (int i = 0; i < RECORDS; i++) {
            assertEquals(stable(unary.getEmbedded(i)), stable(parts.get(i).getEmbedded()));
        }
        Document streamed = parts.get(RECORDS).getDocument();
        assertEquals(unary.getStatus().getStatus(), streamed.getStatus().getStatus());
        assertEquals(unary.getContentType(), streamed.getContentType());
        assertEquals(unary.getOrigin().getParser(), streamed.getOrigin().getParser());
    }

    @Test
    void aSlowReaderGetsEveryRecord() throws Exception {
        // One message at a time, with a pause before asking for the next: the worker waits.
        Reader<FetchAndParseStreamRequest, FetchAndParseStreamResponse> reader =
                new Reader<>(Integer.MAX_VALUE, 1);
        TikaV2ServiceGrpc.newStub(channel).fetchAndParseStream(fetch(), reader);
        reader.await();
        assertEquals(RECORDS + 1, reader.received.size());
        assertTrue(reader.received.get(RECORDS).hasDocument());
    }

    @Test
    void aClientThatStopsReadingIsCutOffAndTheServerCarriesOn() throws Exception {
        Reader<FetchAndParseStreamRequest, FetchAndParseStreamResponse> reader =
                new Reader<>(10, 0);
        TikaV2ServiceGrpc.newStub(channel).fetchAndParseStream(fetch(), reader);
        assertTrue(reader.stopped.await(60, TimeUnit.SECONDS));
        // Long enough for the server to give up on it.
        Thread.sleep(STALL_MILLIS * 4);
        reader.call.request(Integer.MAX_VALUE);
        assertTrue(reader.done.await(60, TimeUnit.SECONDS));

        assertNotNull(reader.error, "the call should have failed");
        assertEquals(Status.Code.RESOURCE_EXHAUSTED, Status.fromThrowable(reader.error).getCode());
        // What the window and gRPC's send buffer held, then nothing more.
        int received = reader.received.size();
        assertTrue(received < RECORDS / 2, "received " + received);
        assertTrue(reader.received.stream().noneMatch(FetchAndParseStreamResponse::hasDocument));

        idle();
        assertEquals(RECORDS + 1, readAll().size());
    }

    @Test
    void cancellingMidStreamFreesTheWorker() throws Exception {
        Reader<FetchAndParseStreamRequest, FetchAndParseStreamResponse> reader =
                new Reader<>(5, 0);
        TikaV2ServiceGrpc.newStub(channel).fetchAndParseStream(fetch(), reader);
        assertTrue(reader.stopped.await(60, TimeUnit.SECONDS));
        reader.call.cancel("the client has what it needs", null);
        assertTrue(reader.done.await(60, TimeUnit.SECONDS));
        assertEquals(Status.Code.CANCELLED, Status.fromThrowable(reader.error).getCode());

        idle();
        assertEquals(RECORDS + 1, readAll().size());
    }

    @Test
    void parsingWritesNoFiles() throws Exception {
        FetchAndParseRequest unary = FetchAndParseRequest.newBuilder()
                .setFetcherId(FETCHER).setFetchKey(WARC_NAME).build();
        // a worker that is already up, so its start-up files are not counted
        TikaV2ServiceGrpc.newBlockingStub(channel).fetchAndParse(unary);

        // the server's and the workers' temp dirs are all under this one
        try (FileActivity files = FileActivity.watch(
                Paths.get(System.getProperty("java.io.tmpdir")), impl.spool.directory())) {
            assertEquals(RECORDS + 1, readAll().size());
            assertEquals(RECORDS, TikaV2ServiceGrpc.newBlockingStub(channel)
                    .fetchAndParse(unary).getDocument().getEmbeddedCount());
            Reader<ParseBytesStreamRequest, ParseBytesStreamResponse> uploaded =
                    upload(ByteString.copyFrom(Files.readAllBytes(warc)), 65536, "upload");
            uploaded.await();
            assertEquals(RECORDS + 1, uploaded.received.size());
            // the http-stream fetcher hands the response body to the parser as it arrives
            Reader<FetchAndParseStreamRequest, FetchAndParseStreamResponse> fromWeb =
                    new Reader<>(Integer.MAX_VALUE, 0);
            TikaV2ServiceGrpc.newStub(channel).fetchAndParseStream(
                    FetchAndParseStreamRequest.newBuilder()
                            .setFetcherId(HTTP_STREAM_FETCHER)
                            .setFetchKey(warcUrl)
                            .build(), fromWeb);
            fromWeb.await();
            assertEquals(RECORDS + 1, fromWeb.received.size());
            Document fetched = fromWeb.received.get(RECORDS).getDocument();
            assertEquals(ParseStatus.Status.STATUS_SUCCESS, fetched.getStatus().getStatus(),
                    fetched.getStatus().toString());
            assertEquals("application/warc", fetched.getContentType());
            assertEquals(List.of(), files.changes(500));
        }
    }

    @Test
    void parseBytesStreamSendsRecordsWhoseBytesCameInPieces() throws Exception {
        byte[] bytes = Files.readAllBytes(warc);
        // 4093 bytes a chunk: record boundaries fall inside chunks
        Reader<ParseBytesStreamRequest, ParseBytesStreamResponse> reader =
                upload(ByteString.copyFrom(bytes), 4093, "crawl-1");
        reader.await();

        List<ParseBytesStreamResponse> parts = reader.received;
        assertEquals(RECORDS + 1, parts.size());
        for (int i = 0; i < RECORDS; i++) {
            assertEquals("crawl-1", parts.get(i).getCorrelationId());
            assertEquals("Page " + i, parts.get(i).getEmbedded().getMetadata().getTitle());
        }
        Document document = parts.get(RECORDS).getDocument();
        assertEquals("crawl-1", parts.get(RECORDS).getCorrelationId());
        assertEquals("crawl-1", document.getId());
        assertEquals(0, document.getEmbeddedCount());
        assertEquals("application/warc", document.getContentType());
        assertEquals(bytes.length, document.getOrigin().getByteSize());
        assertEquals(WARC_NAME, document.getOrigin().getFilename());
        assertEquals(HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(bytes)),
                document.getOrigin().getSha256());
    }

    @Test
    void parseBytesStreamParsesTheUploadWhileItArrives() throws Exception {
        byte[] bytes = Files.readAllBytes(warc);
        int half = bytes.length / 2;
        Reader<ParseBytesStreamRequest, ParseBytesStreamResponse> reader =
                new Reader<>(Integer.MAX_VALUE, 0);
        CountDownLatch firstRecord = new CountDownLatch(1);
        reader.onFirst = firstRecord::countDown;
        StreamObserver<ParseBytesStreamRequest> requests =
                TikaV2ServiceGrpc.newStub(channel).parseBytesStream(reader);
        requests.onNext(header("half"));
        for (int i = 0; i < half; i += 65536) {
            requests.onNext(chunk(ByteString.copyFrom(bytes, i, Math.min(65536, half - i))));
        }
        // Records come back before the client has sent the rest, and nothing is spooled.
        assertTrue(firstRecord.await(30, TimeUnit.SECONDS),
                "no record came back while the second half was still to come");
        assertEquals(List.of(), spoolFiles());
        assertTrue(reader.received.size() < RECORDS);
        requests.onNext(chunk(ByteString.copyFrom(bytes, half, bytes.length - half)));
        requests.onCompleted();
        reader.await();
        assertEquals(RECORDS + 1, reader.received.size());
        assertEquals(bytes.length,
                reader.received.get(RECORDS).getDocument().getOrigin().getByteSize());
    }

    @Test
    void parseBytesStreamCountsTheWholeUploadWhenTheParserStopsEarly() throws Exception {
        // octet-stream: nothing parses it, so the worker stops reading after detection
        byte[] bytes = new byte[8 * 1024 * 1024];
        Reader<ParseBytesStreamRequest, ParseBytesStreamResponse> reader =
                new Reader<>(Integer.MAX_VALUE, 0);
        StreamObserver<ParseBytesStreamRequest> requests =
                TikaV2ServiceGrpc.newStub(channel).parseBytesStream(reader);
        requests.onNext(ParseBytesStreamRequest.newBuilder()
                .setHeader(ParseBytesHeader.newBuilder()
                        .setCorrelationId("blob")
                        .setResourceName("blob.bin"))
                .build());
        for (int i = 0; i < bytes.length; i += 65536) {
            requests.onNext(chunk(ByteString.copyFrom(bytes, i, 65536)));
        }
        requests.onCompleted();
        reader.await();

        assertNull(reader.error);
        Document document = reader.received.get(reader.received.size() - 1).getDocument();
        assertEquals(ParseStatus.Status.STATUS_SUCCESS, document.getStatus().getStatus());
        assertEquals(bytes.length, document.getOrigin().getByteSize());
        assertEquals(HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(bytes)),
                document.getOrigin().getSha256());
    }

    @Test
    void parseBytesStreamDropsAClientThatStopsSending() throws Exception {
        byte[] bytes = Files.readAllBytes(warc);
        Reader<ParseBytesStreamRequest, ParseBytesStreamResponse> reader =
                new Reader<>(Integer.MAX_VALUE, 0);
        StreamObserver<ParseBytesStreamRequest> requests =
                TikaV2ServiceGrpc.newStub(channel).parseBytesStream(reader);
        requests.onNext(header("stalled"));
        requests.onNext(chunk(ByteString.copyFrom(bytes, 0, bytes.length / 2)));
        // and then nothing, without closing its side

        assertTrue(reader.done.await(60, TimeUnit.SECONDS));
        Status status = Status.fromThrowable(reader.error);
        assertEquals(Status.Code.RESOURCE_EXHAUSTED, status.getCode(), status.toString());
        assertTrue(status.getDescription().contains("the client sent nothing for "
                + STALL_MILLIS + " ms"), status.toString());
        // what was parsed before the stall was sent
        assertTrue(reader.received.size() > 0);
        requests.onCompleted();
    }

    @Test
    void parseBytesStreamAnswersAClientThatWaitsForItsRecords() throws Exception {
        byte[] bytes = Files.readAllBytes(warc);
        // writeWarc writes the same records every time, so a WARC of 100 records is as long
        // as the first 100 records of the big one
        int firstRecords = 100;
        int firstBytes =
                (int) Files.size(writeWarc(tempDir.resolve("first.warc"), firstRecords));
        Reader<ParseBytesStreamRequest, ParseBytesStreamResponse> reader =
                new Reader<>(Integer.MAX_VALUE, 0);
        StreamObserver<ParseBytesStreamRequest> requests =
                TikaV2ServiceGrpc.newStub(channel).parseBytesStream(reader);
        requests.onNext(header("waits"));
        requests.onNext(chunk(ByteString.copyFrom(bytes, 0, firstBytes)));
        // The client sends the rest once those records are back. The stall limit ends the
        // call if they do not come.
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
        while (reader.received.size() < firstRecords && reader.done.getCount() > 0) {
            assertTrue(System.nanoTime() < deadline, "no records and no end of the call");
            Thread.sleep(10);
        }
        requests.onNext(chunk(ByteString.copyFrom(bytes, firstBytes, bytes.length - firstBytes)));
        requests.onCompleted();
        reader.await();
        assertEquals(RECORDS + 1, reader.received.size());
    }

    @Test
    void parseBytesStreamRefusesBadStreams() throws Exception {
        TikaV2ServiceGrpc.TikaV2ServiceStub stub = TikaV2ServiceGrpc.newStub(channel);

        Reader<ParseBytesStreamRequest, ParseBytesStreamResponse> noHeader =
                new Reader<>(Integer.MAX_VALUE, 0);
        StreamObserver<ParseBytesStreamRequest> requests = stub.parseBytesStream(noHeader);
        requests.onNext(chunk(ByteString.copyFromUtf8("WARC/1.0")));
        requests.onCompleted();
        assertFailed(noHeader, Status.Code.INVALID_ARGUMENT, "header");

        Reader<ParseBytesStreamRequest, ParseBytesStreamResponse> noContent =
                upload(ByteString.EMPTY, 1, "empty");
        assertFailed(noContent, Status.Code.INVALID_ARGUMENT, "content is required");

        // Over the limit: refused as soon as the chunk that crosses it arrives.
        Reader<ParseBytesStreamRequest, ParseBytesStreamResponse> tooBig =
                new Reader<>(Integer.MAX_VALUE, 0);
        requests = stub.parseBytesStream(tooBig);
        requests.onNext(header("too-big"));
        ByteString mib = ByteString.copyFrom(new byte[1024 * 1024]);
        for (long sent = 0; sent <= MAX_CONTENT_BYTES; sent += mib.size()) {
            requests.onNext(chunk(mib));
        }
        assertFailed(tooBig, Status.Code.RESOURCE_EXHAUSTED, "limit");
        // The same bytes would fail again, so no RetryInfo.
        assertNull(TikaGrpcV2ServerImplTest.retryDelay(tooBig.error));
        requests.onCompleted();

        // The client gives up halfway through its upload.
        Reader<ParseBytesStreamRequest, ParseBytesStreamResponse> abandoned =
                new Reader<>(Integer.MAX_VALUE, 0);
        requests = stub.parseBytesStream(abandoned);
        requests.onNext(header("abandoned"));
        requests.onNext(chunk(mib));
        requests.onError(new RuntimeException("the client gave up"));
        assertTrue(abandoned.done.await(30, TimeUnit.SECONDS));
        // idle() checks the spool is empty again
    }

    @Test
    void parseBytesStreamDropsAClientThatSendsOnlyItsHeader() throws Exception {
        TikaV2ServiceGrpc.TikaV2ServiceStub stub = TikaV2ServiceGrpc.newStub(channel);
        // every place, each taken by a header with no chunk after it
        List<Reader<ParseBytesStreamRequest, ParseBytesStreamResponse>> silent =
                new ArrayList<>();
        List<StreamObserver<ParseBytesStreamRequest>> open = new ArrayList<>();
        for (int i = 0; i < impl.parseBytesMaxConcurrent; i++) {
            Reader<ParseBytesStreamRequest, ParseBytesStreamResponse> reader =
                    new Reader<>(Integer.MAX_VALUE, 0);
            StreamObserver<ParseBytesStreamRequest> requests = stub.parseBytesStream(reader);
            requests.onNext(header("silent-" + i));
            silent.add(reader);
            open.add(requests);
        }

        for (Reader<ParseBytesStreamRequest, ParseBytesStreamResponse> reader : silent) {
            assertFailed(reader, Status.Code.RESOURCE_EXHAUSTED, "the client sent nothing for "
                    + STALL_MILLIS + " ms; 0 bytes had arrived");
        }
        // their places are free again: the next upload is taken and parsed
        Reader<ParseBytesStreamRequest, ParseBytesStreamResponse> next =
                upload(ByteString.copyFrom(Files.readAllBytes(warc)), 65536, "next");
        next.await();
        assertEquals(RECORDS + 1, next.received.size());
        for (StreamObserver<ParseBytesStreamRequest> requests : open) {
            requests.onCompleted();
        }
    }

    private static FetchAndParseStreamRequest fetch() {
        return FetchAndParseStreamRequest.newBuilder()
                .setFetcherId(FETCHER)
                .setFetchKey(WARC_NAME)
                .build();
    }

    private static List<FetchAndParseStreamResponse> readAll() throws Exception {
        Reader<FetchAndParseStreamRequest, FetchAndParseStreamResponse> reader =
                new Reader<>(Integer.MAX_VALUE, 0);
        TikaV2ServiceGrpc.newStub(channel).fetchAndParseStream(fetch(), reader);
        reader.await();
        return reader.received;
    }

    private static Reader<ParseBytesStreamRequest, ParseBytesStreamResponse> upload(
            ByteString content, int chunkBytes, String correlationId) {
        Reader<ParseBytesStreamRequest, ParseBytesStreamResponse> reader =
                new Reader<>(Integer.MAX_VALUE, 0);
        StreamObserver<ParseBytesStreamRequest> requests =
                TikaV2ServiceGrpc.newStub(channel).parseBytesStream(reader);
        requests.onNext(header(correlationId));
        for (int i = 0; i < content.size(); i += chunkBytes) {
            requests.onNext(chunk(content.substring(i, Math.min(content.size(), i + chunkBytes))));
        }
        requests.onCompleted();
        return reader;
    }

    private static ParseBytesStreamRequest header(String correlationId) {
        return ParseBytesStreamRequest.newBuilder()
                .setHeader(ParseBytesHeader.newBuilder()
                        .setCorrelationId(correlationId)
                        .setResourceName(WARC_NAME))
                .build();
    }

    private static ParseBytesStreamRequest chunk(ByteString bytes) {
        return ParseBytesStreamRequest.newBuilder().setChunk(bytes).build();
    }

    private static void assertFailed(Reader<?, ?> reader, Status.Code code, String description)
            throws InterruptedException {
        assertTrue(reader.done.await(60, TimeUnit.SECONDS));
        assertNotNull(reader.error, "the call should have failed");
        Status status = Status.fromThrowable(reader.error);
        assertEquals(code, status.getCode(), status.toString());
        assertTrue(status.getDescription().contains(description), status.toString());
        assertTrue(reader.received.isEmpty());
    }

    private static List<Path> spoolFiles() throws IOException {
        try (Stream<Path> files = Files.list(impl.spool.directory())) {
            return files.toList();
        }
    }

    private static EmbeddedDocument stable(EmbeddedDocument embedded) {
        EmbeddedDocument.Builder builder = embedded.toBuilder().clearExtra();
        embedded.getExtraList().stream()
                .filter(f -> !VOLATILE.contains(f.getKey()))
                .forEach(builder::addExtra);
        return builder.build();
    }

    /**
     * A plain WARC of {@code records} response records, each an HTML page titled
     * "Page n".
     */
    private static Path writeWarc(Path file, int records) throws IOException {
        try (OutputStream out = new BufferedOutputStream(Files.newOutputStream(file))) {
            for (int i = 0; i < records; i++) {
                byte[] body = ("<html><head><title>Page " + i + "</title></head><body>"
                        + ("<p>Record " + i + " of a generated crawl.</p>").repeat(20)
                        + "</body></html>").getBytes(UTF_8);
                byte[] http = ("HTTP/1.1 200 OK\r\n"
                        + "Content-Type: text/html; charset=UTF-8\r\n"
                        + "Content-Length: " + body.length + "\r\n\r\n").getBytes(UTF_8);
                String header = "WARC/1.0\r\n"
                        + "WARC-Type: response\r\n"
                        + "WARC-Record-ID: <urn:uuid:" + new UUID(0, i) + ">\r\n"
                        + "WARC-Date: 2026-01-01T00:00:00Z\r\n"
                        + "WARC-Target-URI: http://example.com/page/" + i + "\r\n"
                        + "Content-Type: application/http; msgtype=response\r\n"
                        + "Content-Length: " + (http.length + body.length) + "\r\n\r\n";
                out.write(header.getBytes(UTF_8));
                out.write(http);
                out.write(body);
                out.write("\r\n\r\n".getBytes(UTF_8));
            }
        }
        return file;
    }

    /**
     * Reads a server stream with manual flow control: asks for one message at a time,
     * after {@code pauseMillis}, and stops asking after {@code stopAfter} messages.
     */
    private static final class Reader<ReqT, R> implements ClientResponseObserver<ReqT, R> {
        final List<R> received = Collections.synchronizedList(new ArrayList<>());
        final CountDownLatch stopped = new CountDownLatch(1);
        final CountDownLatch done = new CountDownLatch(1);
        private final int stopAfter;
        private final long pauseMillis;
        volatile ClientCallStreamObserver<ReqT> call;
        volatile Throwable error;
        volatile Runnable onFirst;

        Reader(int stopAfter, long pauseMillis) {
            this.stopAfter = stopAfter;
            this.pauseMillis = pauseMillis;
        }

        @Override
        public void beforeStart(ClientCallStreamObserver<ReqT> requestStream) {
            call = requestStream;
            requestStream.disableAutoRequestWithInitial(1);
        }

        @Override
        public void onNext(R value) {
            received.add(value);
            if (received.size() == 1 && onFirst != null) {
                onFirst.run();
            }
            if (received.size() >= stopAfter) {
                stopped.countDown();
                return;
            }
            if (pauseMillis > 0) {
                try {
                    Thread.sleep(pauseMillis);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }
            call.request(1);
        }

        @Override
        public void onError(Throwable t) {
            error = t;
            done.countDown();
        }

        @Override
        public void onCompleted() {
            done.countDown();
        }

        /** Waits for the call to complete, and fails if it failed. */
        void await() throws InterruptedException {
            assertTrue(done.await(120, TimeUnit.SECONDS), "no reply in time");
            if (error != null) {
                throw new AssertionError(error);
            }
        }
    }
}
