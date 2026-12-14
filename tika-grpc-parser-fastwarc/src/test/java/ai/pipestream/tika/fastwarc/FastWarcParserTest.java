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
package ai.pipestream.tika.fastwarc;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.InterruptedIOException;
import java.io.SequenceInputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import com.google.protobuf.ByteString;
import com.google.protobuf.Timestamp;
import fastwarc.v1.Warc.HeaderBlock;
import fastwarc.v1.Warc.HeaderField;
import fastwarc.v1.Warc.RecordMetadata;
import fastwarc.v1.Warc.WarcRecordType;
import fastwarc.v1.WarcServiceGrpc;
import fastwarc.v1.WarcServiceOuterClass.ParseWarcRequest;
import fastwarc.v1.WarcServiceOuterClass.ParseWarcResponse;
import fastwarc.v1.WarcServiceOuterClass.PayloadChunk;
import fastwarc.v1.WarcServiceOuterClass.RecordBatch;
import fastwarc.v1.WarcServiceOuterClass.RecordEnd;
import fastwarc.v1.WarcServiceOuterClass.RecordError;
import fastwarc.v1.WarcServiceOuterClass.RecordStart;
import io.grpc.BindableService;
import io.grpc.Channel;
import io.grpc.ManagedChannel;
import io.grpc.Server;
import io.grpc.Status;
import io.grpc.inprocess.InProcessChannelBuilder;
import io.grpc.inprocess.InProcessServerBuilder;
import io.grpc.stub.StreamObserver;
import org.junit.jupiter.api.Test;
import org.xml.sax.ContentHandler;
import org.xml.sax.SAXException;

import org.apache.tika.io.TikaInputStream;
import org.apache.tika.metadata.HttpHeaders;
import org.apache.tika.metadata.Metadata;
import org.apache.tika.metadata.TikaCoreProperties;
import org.apache.tika.metadata.WARC;
import org.apache.tika.mime.MediaTypeRegistry;
import org.apache.tika.parser.AutoDetectParser;
import org.apache.tika.parser.CompositeParser;
import org.apache.tika.parser.ParseContext;
import org.apache.tika.parser.Parser;
import org.apache.tika.parser.RecursiveParserWrapper;
import org.apache.tika.parser.warc.WARCParser;
import org.apache.tika.sax.BasicContentHandlerFactory;
import org.apache.tika.sax.RecursiveParserWrapperHandler;

/** The mapping, against a scripted service: what Tika makes of each ParseWarc event. */
public class FastWarcParserTest {

    @Test
    void recordsInBatchesErrorsAndAbortedRecords() throws Exception {
        List<ParseWarcResponse> events = new ArrayList<>();
        // a page whose payload arrives in two chunks, inside one batch
        events.add(batch(start("https://example.com/a", 10, "text/html"),
                chunk("<html><body><p>Hello "), chunk("there</p></body></html>"), end()));
        // a recoverable error: noted on the archive, the stream goes on
        events.add(error(500, true, "bad HTTP header"));
        // a record cut off by a non-recoverable error is not passed on
        events.add(start("https://example.com/broken", 900, "text/html"));
        events.add(chunk("<html>half"));
        events.add(error(950, false, "truncated record"));
        events.add(end());
        events.add(start("https://example.com/b", 2000, "text/plain"));
        events.add(chunk("second page"));
        events.add(end());

        List<Metadata> docs = parse(events);

        assertEquals(3, docs.size());
        Metadata archive = docs.get(0);
        assertEquals(2, archive.getInt(FastWarcParser.RECORDS));
        List<String> warnings = List.of(archive.getValues(WARC.WARC_WARNING));
        assertEquals(List.of("at 500: bad HTTP header", "at 950: truncated record"), warnings);

        Metadata a = docs.get(1);
        assertEquals("https://example.com/a", a.get(WARCParser.WARC_HEADER.key("WARC-Target-URI")));
        assertEquals("response", a.get(FastWarcParser.RECORD_TYPE));
        assertEquals(10, a.getInt(FastWarcParser.STREAM_POS));
        assertEquals("200", a.get(WARCParser.WARC_HTTP_STATUS));
        assertEquals("OK", a.get(WARCParser.WARC_HTTP_STATUS_REASON));
        assertEquals("text/html", a.get(WARCParser.WARC_HTTP_HEADER.key("Content-Type")));
        assertEquals("<urn:uuid:10>", a.get(WARC.WARC_RECORD_ID));
        assertEquals("/10", a.get(TikaCoreProperties.EMBEDDED_RESOURCE_PATH));
        assertEquals("2026-12-12T00:00:00Z", a.get(FastWarcParser.RECORD_DATE));
        assertTrue(a.get(TikaCoreProperties.TIKA_CONTENT).contains("Hello there"));

        Metadata b = docs.get(2);
        assertEquals("https://example.com/b", b.get(WARCParser.WARC_HEADER.key("WARC-Target-URI")));
        assertEquals("second page", b.get(TikaCoreProperties.TIKA_CONTENT).trim());
        assertEquals("/2000", b.get(TikaCoreProperties.EMBEDDED_RESOURCE_PATH));
    }

    @Test
    void aServiceThatFailsMidStreamKeepsTheRecordsBeforeIt() throws Exception {
        List<ParseWarcResponse> events = List.of(
                start("https://example.com/a", 10, "text/plain"), chunk("first"), end(),
                start("https://example.com/b", 500, "text/plain"), chunk("second"), end(),
                start("https://example.com/c", 900, "text/plain"), chunk("half of it"));

        Parsed parsed = parse(replying(events, Status.UNAVAILABLE.withDescription("node lost")),
                FastWarcParser.MAX_PAYLOAD_BYTES, new ByteArrayInputStream(WARC_HEAD), handler());

        assertNotNull(parsed.failure());
        assertTrue(parsed.failure().getMessage().contains("UNAVAILABLE"),
                parsed.failure().getMessage());
        List<Metadata> docs = parsed.docs();
        assertEquals(3, docs.size(), "the archive and the two finished records");
        assertTrue(docs.get(0).get(TikaCoreProperties.CONTAINER_EXCEPTION).contains("node lost"));
        assertEquals(2, docs.get(0).getInt(FastWarcParser.RECORDS));
        assertEquals("first", docs.get(1).get(TikaCoreProperties.TIKA_CONTENT).trim());
        assertEquals("second", docs.get(2).get(TikaCoreProperties.TIKA_CONTENT).trim());
    }

    @Test
    void aPayloadOverTheLimitIsCutAndMarked() throws Exception {
        List<ParseWarcResponse> events = List.of(
                start("https://example.com/big", 10, "text/plain"),
                chunk("0123456789"), chunk("abcdefghij"), chunk("ABCDE"), end());

        Parsed parsed = parse(replying(events, null), 12, new ByteArrayInputStream(WARC_HEAD),
                handler());

        assertNull(parsed.failure());
        Metadata big = parsed.docs().get(1);
        assertEquals(true, big.getBoolean(FastWarcParser.PAYLOAD_TRUNCATED));
        assertEquals(25, big.getInt(FastWarcParser.PAYLOAD_LENGTH));
        assertEquals("12", big.get(HttpHeaders.CONTENT_LENGTH));
        assertEquals("0123456789ab", big.get(TikaCoreProperties.TIKA_CONTENT).trim());
    }

    @Test
    void recordsReachTikaWhileTheArchiveIsStillBeingSent() throws Exception {
        CountDownLatch firstRecord = new CountDownLatch(1);
        // The service answers the first chunk with a record, before the rest arrives.
        WarcServiceGrpc.WarcServiceImplBase service = new WarcServiceGrpc.WarcServiceImplBase() {
            @Override
            public StreamObserver<ParseWarcRequest> parseWarc(
                    StreamObserver<ParseWarcResponse> reply) {
                return new StreamObserver<>() {
                    private boolean answered;

                    @Override
                    public void onNext(ParseWarcRequest request) {
                        if (request.hasChunk() && !answered) {
                            answered = true;
                            reply.onNext(start("https://example.com/early", 0, "text/plain"));
                            reply.onNext(chunk("early"));
                            reply.onNext(end());
                        }
                    }

                    @Override
                    public void onError(Throwable t) {
                    }

                    @Override
                    public void onCompleted() {
                        reply.onNext(start("https://example.com/late", 9000, "text/plain"));
                        reply.onNext(chunk("late"));
                        reply.onNext(end());
                        reply.onCompleted();
                    }
                };
            }
        };
        // The archive's second half is held back until Tika has the first record.
        byte[] head = new byte[2 * FastWarcParser.CHUNK_BYTES];
        Arrays.fill(head, (byte) ' ');
        System.arraycopy(WARC_HEAD, 0, head, 0, WARC_HEAD.length);
        // [0]: the tail was asked for; [1]: it was asked for before any record came
        boolean[] asked = new boolean[2];
        InputStream archive = new SequenceInputStream(new ByteArrayInputStream(head),
                new InputStream() {
                    private final InputStream tail = new ByteArrayInputStream(new byte[1000]);

                    @Override
                    public int read() throws IOException {
                        asked[0] = true;
                        try {
                            if (!firstRecord.await(10, TimeUnit.SECONDS)) {
                                asked[1] = true;
                            }
                        } catch (InterruptedException e) {
                            throw new InterruptedIOException();
                        }
                        return tail.read();
                    }
                });
        RecursiveParserWrapperHandler handler = new RecursiveParserWrapperHandler(
                new BasicContentHandlerFactory(BasicContentHandlerFactory.HANDLER_TYPE.TEXT, -1)) {
            @Override
            public void endEmbeddedDocument(ContentHandler contentHandler, Metadata metadata)
                    throws SAXException {
                super.endEmbeddedDocument(contentHandler, metadata);
                firstRecord.countDown();
            }
        };

        Parsed parsed = parse(service, FastWarcParser.MAX_PAYLOAD_BYTES, archive, handler);

        assertNull(parsed.failure());
        assertTrue(asked[0]);
        assertFalse(asked[1], "no record was parsed before the whole archive was sent");
        assertEquals(3, parsed.docs().size());
        assertEquals("early", parsed.docs().get(1).get(TikaCoreProperties.TIKA_CONTENT).trim());
        assertEquals("late", parsed.docs().get(2).get(TikaCoreProperties.TIKA_CONTENT).trim());
    }

    @Test
    void parsingAnArchiveWritesNoFiles() throws Exception {
        List<ParseWarcResponse> events = new ArrayList<>();
        for (int i = 0; i < 500; i++) {
            events.add(batch(start("https://example.com/" + i, i * 1000L, "text/html"),
                    chunk("<html><head><title>Page " + i + "</title></head><body>"),
                    chunk("<p>a page</p></body></html>"), end()));
        }
        // 8 MiB, sent to the service in chunks as it is read
        byte[] archive = new byte[8 * 1024 * 1024];
        Arrays.fill(archive, (byte) ' ');
        System.arraycopy(WARC_HEAD, 0, archive, 0, WARC_HEAD.length);

        try (FileActivity files = FileActivity.watch(Paths.get(System.getProperty("java.io.tmpdir")))) {
            Parsed parsed = parse(replying(events, null), FastWarcParser.MAX_PAYLOAD_BYTES,
                    new ByteArrayInputStream(archive), handler());
            assertNull(parsed.failure());
            assertEquals(501, parsed.docs().size());
            assertEquals(List.of(), files.changes(500));
        }
    }

    // a gzip-less WARC header, so Tika detects application/warc
    private static final byte[] WARC_HEAD =
            "WARC/1.0\r\nWARC-Type: warcinfo\r\n\r\n".getBytes(StandardCharsets.US_ASCII);

    private static List<Metadata> parse(List<ParseWarcResponse> events) throws Exception {
        Parsed parsed = parse(replying(events, null), FastWarcParser.MAX_PAYLOAD_BYTES,
                new ByteArrayInputStream(WARC_HEAD), handler());
        if (parsed.failure() != null) {
            throw parsed.failure();
        }
        return parsed.docs();
    }

    /** A service that takes the whole upload, then sends {@code events} and ends with {@code status}. */
    private static WarcServiceGrpc.WarcServiceImplBase replying(List<ParseWarcResponse> events,
                                                                Status status) {
        return new WarcServiceGrpc.WarcServiceImplBase() {
            @Override
            public StreamObserver<ParseWarcRequest> parseWarc(
                    StreamObserver<ParseWarcResponse> reply) {
                return new StreamObserver<>() {
                    @Override
                    public void onNext(ParseWarcRequest request) {
                    }

                    @Override
                    public void onError(Throwable t) {
                    }

                    @Override
                    public void onCompleted() {
                        events.forEach(reply::onNext);
                        if (status == null) {
                            reply.onCompleted();
                        } else {
                            reply.onError(status.asRuntimeException());
                        }
                    }
                };
            }
        };
    }

    private static RecursiveParserWrapperHandler handler() {
        return new RecursiveParserWrapperHandler(
                new BasicContentHandlerFactory(BasicContentHandlerFactory.HANDLER_TYPE.TEXT, -1));
    }

    private record Parsed(List<Metadata> docs, Exception failure) {
    }

    /** Parses {@code archive} with a FastWarcParser that calls {@code service} in process. */
    private static Parsed parse(BindableService service, int maxPayloadBytes, InputStream archive,
                                RecursiveParserWrapperHandler handler) throws Exception {
        String name = "fastwarc-script-" + System.nanoTime();
        Server server = InProcessServerBuilder.forName(name).addService(service).build().start();
        ManagedChannel channel = InProcessChannelBuilder.forName(name).build();
        try {
            FastWarcParser scripted = new FastWarcParser() {
                @Override
                public Channel channel() {
                    return channel;
                }

                @Override
                protected int maxPayloadBytes() {
                    return maxPayloadBytes;
                }
            };
            Parser parser = new AutoDetectParser(new CompositeParser(
                    MediaTypeRegistry.getDefaultRegistry(),
                    FastWarcParserLiveTest.withoutFastWarc(), scripted));
            Metadata metadata = new Metadata();
            metadata.set(TikaCoreProperties.RESOURCE_NAME_KEY, "scripted.warc");
            Exception failure = null;
            try (TikaInputStream tis = TikaInputStream.get(archive)) {
                new RecursiveParserWrapper(parser).parse(tis, handler, metadata,
                        new ParseContext());
            } catch (Exception e) {
                failure = e;
            }
            return new Parsed(handler.getMetadataList(), failure);
        } finally {
            channel.shutdownNow();
            server.shutdownNow();
        }
    }

    private static ParseWarcResponse start(String uri, long pos, String type) {
        HeaderBlock warc = HeaderBlock.newBuilder()
                .addFields(field("WARC-Type", "response"))
                .addFields(field("WARC-Target-URI", uri)).build();
        HeaderBlock http = HeaderBlock.newBuilder()
                .setStatusLine(ByteString.copyFromUtf8("HTTP/1.1 200 OK"))
                .addFields(field("Content-Type", type)).build();
        RecordMetadata metadata = RecordMetadata.newBuilder()
                .setRecordType(WarcRecordType.WARC_RECORD_TYPE_RESPONSE)
                .setWarcHeaders(warc).setHttpHeaders(http).setHttpParsed(true).setIsHttp(true)
                .setHttpContentType(type).setRecordId("<urn:uuid:" + pos + ">").setStreamPos(pos)
                .setRecordDate(Timestamp.newBuilder().setSeconds(1_797_033_600L)).build();
        return ParseWarcResponse.newBuilder()
                .setRecordStart(RecordStart.newBuilder().setMetadata(metadata)).build();
    }

    private static HeaderField field(String name, String value) {
        return HeaderField.newBuilder().setName(ByteString.copyFromUtf8(name))
                .setValue(ByteString.copyFromUtf8(value)).build();
    }

    private static ParseWarcResponse chunk(String data) {
        return ParseWarcResponse.newBuilder().setPayloadChunk(
                PayloadChunk.newBuilder().setData(ByteString.copyFromUtf8(data))).build();
    }

    private static ParseWarcResponse end() {
        return ParseWarcResponse.newBuilder().setRecordEnd(RecordEnd.getDefaultInstance())
                .build();
    }

    private static ParseWarcResponse error(long pos, boolean recoverable, String message) {
        return ParseWarcResponse.newBuilder().setRecordError(RecordError.newBuilder()
                .setStreamPos(pos).setRecoverable(recoverable).setMessage(message)).build();
    }

    private static ParseWarcResponse batch(ParseWarcResponse... items) {
        return ParseWarcResponse.newBuilder()
                .setBatch(RecordBatch.newBuilder().addAllItems(List.of(items))).build();
    }
}
