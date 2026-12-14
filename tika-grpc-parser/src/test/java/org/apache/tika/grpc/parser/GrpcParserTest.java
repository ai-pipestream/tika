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
package org.apache.tika.grpc.parser;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import io.grpc.Channel;
import io.grpc.ManagedChannel;
import io.grpc.Server;
import io.grpc.inprocess.InProcessChannelBuilder;
import io.grpc.inprocess.InProcessServerBuilder;
import io.grpc.stub.StreamObserver;
import org.example.sections.SectionsParser;
import org.example.sections.SectionsServer;
import org.example.sections.StreamingSectionsParser;
import org.example.sections.v1.Section;
import org.example.sections.v1.SectionServiceGrpc;
import org.example.sections.v1.SplitRequest;
import org.example.sections.v1.SplitResponse;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import org.apache.tika.exception.TikaException;
import org.apache.tika.io.TikaInputStream;
import org.apache.tika.metadata.HttpHeaders;
import org.apache.tika.metadata.Metadata;
import org.apache.tika.metadata.Property;
import org.apache.tika.metadata.TikaCoreProperties;
import org.apache.tika.parser.AutoDetectParser;
import org.apache.tika.parser.ParseContext;
import org.apache.tika.parser.Parser;
import org.apache.tika.parser.RecursiveParserWrapper;
import org.apache.tika.sax.BasicContentHandlerFactory;
import org.apache.tika.sax.RecursiveParserWrapperHandler;

public class GrpcParserTest {

    private static final String DOC = "preamble is ignored\n"
            + "# Alpha\none two three\n"
            + "# Beta\nfour five\n"
            + "# Gamma\nsix\n";

    @BeforeAll
    static void start() throws IOException {
        SectionsServer.start();
    }

    @AfterAll
    static void stop() {
        SectionsServer.stop();
    }

    @Test
    void unaryPluginIsFoundAndItsSectionsAreParsedByTika() throws Exception {
        List<Metadata> docs = parse(new AutoDetectParser(), "doc.sections", bytes(DOC));

        assertEquals(4, docs.size());
        Metadata container = docs.get(0);
        assertEquals("text/x-sections", container.get(HttpHeaders.CONTENT_TYPE));
        assertTrue(Arrays.asList(container.getValues(TikaCoreProperties.TIKA_PARSED_BY))
                .contains(SectionsParser.class.getName()));
        assertEquals(3, container.getInt(SectionsParser.SECTIONS));
        assertTrue(container.get(TikaCoreProperties.TIKA_CONTENT).contains("Beta"));

        assertSection(docs.get(1), "Alpha", 3, "one two three");
        assertSection(docs.get(2), "Beta", 2, "four five");
        assertSection(docs.get(3), "Gamma", 1, "six");
    }

    @Test
    void streamingPluginSendsChunksAndMapsEachReplyInOrder() throws Exception {
        StringBuilder doc = new StringBuilder();
        int sections = 500;
        for (int i = 0; i < sections; i++) {
            doc.append("# Section ").append(i).append("\nword ".repeat(i % 7 + 1)).append('\n');
        }
        List<Metadata> docs = parse(new AutoDetectParser(), "doc.sections-stream",
                bytes(doc.toString()));

        assertEquals(sections + 1, docs.size());
        assertEquals(sections, docs.get(0).getInt(SectionsParser.SECTIONS));
        for (int i = 0; i < sections; i++) {
            Metadata child = docs.get(i + 1);
            assertEquals("Section " + i, child.get(TikaCoreProperties.TITLE));
            assertEquals(i % 7 + 1, child.getInt(SectionsParser.WORDS));
        }
    }

    @Test
    void keysAreDeclaredWithTheirTypes() {
        assertEquals(Property.ValueType.INTEGER,
                Property.get("sections:count").getValueType());
        assertEquals(Property.ValueType.INTEGER,
                Property.get("sections:words").getValueType());
    }

    @Test
    void serviceErrorFailsTheParseWithItsStatus() {
        TikaException e = assertThrows(TikaException.class,
                () -> parseDirect(new SectionsParser(), bytes("# A\nFAIL\n")));
        assertTrue(e.getMessage().contains("INVALID_ARGUMENT"), e.getMessage());
        assertTrue(e.getMessage().contains("no FAIL allowed"), e.getMessage());

        e = assertThrows(TikaException.class,
                () -> parseDirect(new StreamingSectionsParser(), bytes("# A\nFAIL\n")));
        assertTrue(e.getMessage().contains("INVALID_ARGUMENT"), e.getMessage());
    }

    @Test
    void aServiceThatNeverAnswersFailsTheParseAtItsDeadline() throws Exception {
        String name = "tika-grpc-parser-silent-" + System.nanoTime();
        CountDownLatch called = new CountDownLatch(1);
        Server silent = InProcessServerBuilder.forName(name)
                .addService(new SectionServiceGrpc.SectionServiceImplBase() {
                    @Override
                    public void split(SplitRequest request,
                                      StreamObserver<SplitResponse> reply) {
                        // takes the request and never answers
                        called.countDown();
                    }
                }).build().start();
        ManagedChannel channel = InProcessChannelBuilder.forName(name).build();
        try {
            SectionsParser slow = new SectionsParser() {
                @Override
                public Channel channel() {
                    return channel;
                }

                @Override
                public long deadlineMillis() {
                    return 300;
                }
            };
            long start = System.nanoTime();
            TikaException e = assertThrows(TikaException.class,
                    () -> parseDirect(slow, bytes(DOC)));
            long millis = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);
            assertTrue(called.await(1, TimeUnit.SECONDS), "the service was never called");
            assertTrue(e.getMessage().contains("DEADLINE_EXCEEDED"), e.getMessage());
            assertTrue(millis < 10_000, "took " + millis + " ms");
        } finally {
            channel.shutdownNow();
            silent.shutdownNow();
        }
    }

    @Test
    void unreachableServiceFailsTheParse() {
        SectionsParser down = new SectionsParser() {
            @Override
            public Channel channel() {
                return GrpcChannels.get("localhost:1");
            }

            @Override
            public long deadlineMillis() {
                return 5_000;
            }
        };
        TikaException e = assertThrows(TikaException.class,
                () -> parseDirect(down, bytes(DOC)));
        assertTrue(e.getMessage().contains("UNAVAILABLE"), e.getMessage());
    }

    @Test
    void mappingFailureCancelsTheCall() throws Exception {
        SectionsServer.cancelled = new CountDownLatch(1);
        StreamingSectionsParser failing = new StreamingSectionsParser() {
            @Override
            public void map(Section reply, GrpcParserOutput out) throws TikaException {
                throw new TikaException("cannot map " + reply.getHeading());
            }
        };
        TikaException e = assertThrows(TikaException.class,
                () -> parseDirect(failing, bytes(DOC + "# Delta\nseven\n")));
        assertEquals("cannot map Alpha", e.getMessage());
        assertTrue(SectionsServer.cancelled.await(10, TimeUnit.SECONDS),
                "the service saw no cancel");
    }

    @Test
    void unreadableDocumentCancelsTheCallAndFailsTheParse() throws Exception {
        SectionsServer.cancelled = new CountDownLatch(1);
        InputStream broken = new InputStream() {
            private int left = 1000;

            @Override
            public int read() throws IOException {
                if (left <= 0) {
                    throw new IOException("disk on fire");
                }
                left--;
                return 'x';
            }

            @Override
            public int read(byte[] b, int off, int len) throws IOException {
                if (left <= 0) {
                    throw new IOException("disk on fire");
                }
                int n = Math.min(len, left);
                Arrays.fill(b, off, off + n, (byte) 'x');
                left -= n;
                return n;
            }
        };
        TikaException e = assertThrows(TikaException.class,
                () -> parseDirect(new StreamingSectionsParser(), TikaInputStream.get(broken)));
        assertTrue(e.getMessage().contains("CANCELLED"), e.getMessage());
        assertInstanceOf(IOException.class, e.getCause());
        assertTrue(SectionsServer.cancelled.await(10, TimeUnit.SECONDS),
                "the service saw no cancel");
    }

    @Test
    void aUnaryMethodTakesExactlyOneRequest() {
        SectionsParser twice = new SectionsParser() {
            @Override
            public void send(TikaInputStream stream, Metadata metadata,
                             Requests<org.example.sections.v1.SplitRequest> requests)
                    throws IOException {
                super.send(stream, metadata, requests);
                super.send(stream, metadata, requests);
            }
        };
        TikaException e = assertThrows(TikaException.class,
                () -> parseDirect(twice, bytes(DOC)));
        assertTrue(e.getMessage().contains("exactly one request"), e.getMessage());
    }

    private static void assertSection(Metadata child, String title, int words, String text) {
        assertEquals(title, child.get(TikaCoreProperties.TITLE));
        assertEquals(words, child.getInt(SectionsParser.WORDS));
        assertTrue(child.get(HttpHeaders.CONTENT_TYPE).startsWith("text/plain"),
                child.get(HttpHeaders.CONTENT_TYPE));
        // the text handler writes the title first, then the body
        assertTrue(child.get(TikaCoreProperties.TIKA_CONTENT).trim().endsWith(text),
                child.get(TikaCoreProperties.TIKA_CONTENT));
    }

    private static List<Metadata> parse(Parser parser, String name, byte[] content)
            throws Exception {
        RecursiveParserWrapper wrapper = new RecursiveParserWrapper(parser);
        RecursiveParserWrapperHandler handler = new RecursiveParserWrapperHandler(
                new BasicContentHandlerFactory(BasicContentHandlerFactory.HANDLER_TYPE.TEXT, -1));
        Metadata metadata = new Metadata();
        metadata.set(TikaCoreProperties.RESOURCE_NAME_KEY, name);
        try (TikaInputStream tis = TikaInputStream.get(content)) {
            wrapper.parse(tis, handler, metadata, new ParseContext());
        }
        return handler.getMetadataList();
    }

    private static void parseDirect(Parser parser, byte[] content) throws Exception {
        parseDirect(parser, TikaInputStream.get(new ByteArrayInputStream(content)));
    }

    private static void parseDirect(Parser parser, TikaInputStream tis) throws Exception {
        try (tis) {
            parser.parse(tis, new org.xml.sax.helpers.DefaultHandler(), new Metadata(),
                    new ParseContext());
        }
    }

    private static byte[] bytes(String s) {
        return s.getBytes(StandardCharsets.UTF_8);
    }
}
