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
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.BufferedOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import io.grpc.Grpc;
import io.grpc.InsecureServerCredentials;
import io.grpc.ManagedChannel;
import io.grpc.Server;
import io.grpc.Status;
import io.grpc.netty.shaded.io.grpc.netty.NettyChannelBuilder;
import io.grpc.stub.ClientCallStreamObserver;
import io.grpc.stub.ClientResponseObserver;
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
import org.apache.tika.grpc.v2.ParseStatus;
import org.apache.tika.grpc.v2.TikaV2ServiceGrpc;
import org.apache.tika.serialization.config.JsonConfigHelper;

/**
 * FetchAndParseStream sends a WARC's records as the parse reaches them,
 * at the pace the client reads, over a real HTTP/2 connection.
 */
public class TikaGrpcV2StreamingTest {

    private static final int RECORDS = 3000;
    private static final int NUM_CLIENTS = 2;
    private static final long STALL_MILLIS = 1000;
    private static final String FETCHER = "nick1.is.cool.super-fs";
    private static final String WARC_NAME = "generated.warc";
    private static final Set<String> VOLATILE = Set.of("tk:parse-time-millis", "fs:accessed");

    @TempDir
    static Path tempDir;

    private static Path warc;
    private static TikaGrpcServerImpl impl;
    private static Server server;
    private static ManagedChannel channel;

    @BeforeAll
    static void start() throws Exception {
        Path files = Files.createDirectories(tempDir.resolve("files"));
        warc = writeWarc(files.resolve(WARC_NAME), RECORDS);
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
                .put("streamStallTimeoutMillis", STALL_MILLIS);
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
    void fetchingAndParsingWritesNoFiles() throws Exception {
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
            assertEquals(List.of(), files.changes(500));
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
