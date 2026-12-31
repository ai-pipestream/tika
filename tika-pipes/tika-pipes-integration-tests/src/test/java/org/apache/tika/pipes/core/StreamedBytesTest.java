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
package org.apache.tika.pipes.core;

import static java.nio.charset.StandardCharsets.US_ASCII;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.io.InputStream;
import java.io.InterruptedIOException;
import java.net.SocketTimeoutException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicBoolean;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import org.apache.tika.config.loader.TikaJsonConfig;
import org.apache.tika.metadata.Metadata;
import org.apache.tika.metadata.TikaCoreProperties;
import org.apache.tika.parser.ParseContext;
import org.apache.tika.pipes.api.FetchEmitTuple;
import org.apache.tika.pipes.api.ParseMode;
import org.apache.tika.pipes.api.PipesResult;
import org.apache.tika.pipes.api.emitter.EmitKey;
import org.apache.tika.pipes.api.fetcher.FetchKey;
import org.apache.tika.pipes.core.fetcher.BytesFetcher;
import org.apache.tika.pipes.core.fetcher.StreamedBytes;

/** Document bytes the worker pulls from the parent as it parses: {@link StreamedBytes}. */
public class StreamedBytesTest {

    private static final int LINE = "line 0000000\n".length();

    @Test
    public void aLargeTextIsReadThroughWhole(@TempDir Path tmp) throws Exception {
        try (PipesClient client = client(tmp, PluginsTestHelper.DEFAULT_TEMPLATE_NAME)) {
            assertReadThrough(client, 6 * 1024 * 1024);
        }
    }

    @Test
    public void theSharedServerStreamsBytesToo(@TempDir Path tmp) throws Exception {
        try (PipesClient client = client(tmp, "tika-config-shared-server.json")) {
            assertReadThrough(client, 3 * 1024 * 1024);
        }
    }

    @Test
    public void aParserThatStopsEarlyLeavesTheRestUnreadAndTheClientCarriesOn(
            @TempDir Path tmp) throws Exception {
        try (PipesClient client = client(tmp, PluginsTestHelper.DEFAULT_TEMPLATE_NAME)) {
            long size = 32L * 1024 * 1024;
            // octet-stream: nothing parses it, so nothing reads past detection
            Source zeros = new Source(size, -1) {
                @Override
                byte at(long pos) {
                    return 0;
                }
            };
            PipesResult result = client.process(tuple("blob.bin", zeros, null));

            assertEquals(PipesResult.RESULT_STATUS.PARSE_SUCCESS, result.status());
            assertTrue(zeros.served < 12 * 1024 * 1024, "the worker asked for "
                    + zeros.served + " bytes of " + size);
            // the replies to what it asked for and did not read were skipped, in order
            assertReadThrough(client, 1024 * 1024);
        }
    }

    @Test
    public void aSourceThatFailsMidwayFailsTheParseAndTheClientCarriesOn(@TempDir Path tmp)
            throws Exception {
        try (PipesClient client = client(tmp, PluginsTestHelper.DEFAULT_TEMPLATE_NAME)) {
            Source failing = new Source(8L * 1024 * 1024, 1024 * 1024);
            PipesResult result = client.process(tuple("cut.txt", failing, null));

            assertNotEquals(PipesResult.RESULT_STATUS.PARSE_SUCCESS, result.status());
            Metadata container = result.emitData().getMetadataList().get(0);
            String trace = container.get(TikaCoreProperties.CONTAINER_EXCEPTION);
            assertTrue(trace != null && trace.contains("the upload was cut off"),
                    result.status() + ": " + trace);
            assertEquals(0, failing.readsAfterEnd, "the source was read again after it failed");
            assertReadThrough(client, 1024 * 1024);
        }
    }

    @Test
    @Timeout(20)
    public void aSourceThatThrowsUncheckedFailsTheParseAndTheClientCarriesOn(@TempDir Path tmp)
            throws Exception {
        try (PipesClient client = client(tmp, PluginsTestHelper.DEFAULT_TEMPLATE_NAME)) {
            assertFailsTheParse(client, new Source(8L * 1024 * 1024, 1024 * 1024) {
                @Override
                void fail() {
                    throw new IllegalStateException("the source broke");
                }
            }, "the source broke");
        }
    }

    @Test
    @Timeout(20)
    public void aSourceThatTimesOutFailsTheParseAndTheClientCarriesOn(@TempDir Path tmp)
            throws Exception {
        try (PipesClient client = client(tmp, PluginsTestHelper.DEFAULT_TEMPLATE_NAME)) {
            assertFailsTheParse(client, new Source(8L * 1024 * 1024, 1024 * 1024) {
                @Override
                void fail() throws IOException {
                    throw new SocketTimeoutException("the source timed out");
                }
            }, "the source timed out");
        }
    }

    @Test
    @Timeout(20)
    public void aParseThatEndsWhileTheSourceWaitsReturnsAndTheClientCarriesOn(@TempDir Path tmp)
            throws Exception {
        try (PipesClient client = client(tmp, PluginsTestHelper.DEFAULT_TEMPLATE_NAME)) {
            AtomicBoolean interrupted = new AtomicBoolean();
            // octet-stream: the parse ends after detection, with pieces still asked for
            Source waiting = new Source(32L * 1024 * 1024, 1024 * 1024) {
                @Override
                byte at(long pos) {
                    return 0;
                }

                @Override
                void fail() throws IOException {
                    try {
                        new CountDownLatch(1).await();
                    } catch (InterruptedException e) {
                        interrupted.set(true);
                        throw new InterruptedIOException("interrupted waiting for bytes");
                    }
                }
            };
            PipesResult result = client.process(tuple("blob.bin", waiting, null));

            assertEquals(PipesResult.RESULT_STATUS.PARSE_SUCCESS, result.status());
            assertTrue(interrupted.get(), "the read that waited was not ended");
            assertReadThrough(client, 1024 * 1024);
        }
    }

    @Test
    @Timeout(20)
    public void anInterruptedCallerReturnsOnlyOnceTheSourceIsNoLongerRead(@TempDir Path tmp)
            throws Exception {
        try (PipesClient client = client(tmp, PluginsTestHelper.DEFAULT_TEMPLATE_NAME)) {
            Thread caller = Thread.currentThread();
            AtomicBoolean readEnded = new AtomicBoolean();
            // octet-stream: the parse ends after detection, while a read of the source waits
            Source slowToStop = new Source(32L * 1024 * 1024, 1024 * 1024) {
                @Override
                byte at(long pos) {
                    return 0;
                }

                @Override
                void fail() throws IOException {
                    try {
                        new CountDownLatch(1).await();
                    } catch (InterruptedException e) {
                        // the client is ending this read: interrupt its caller, and take a while
                        caller.interrupt();
                        long until = System.nanoTime() + 300_000_000L;
                        while (System.nanoTime() < until) {
                            Thread.onSpinWait();
                        }
                        readEnded.set(true);
                        throw new InterruptedIOException("interrupted waiting for bytes");
                    }
                }
            };
            PipesResult result = client.process(tuple("blob.bin", slowToStop, null));

            assertTrue(readEnded.get(), "the client returned while the source was being read");
            assertTrue(Thread.interrupted(), "the caller's interrupt was lost");
            assertEquals(PipesResult.RESULT_STATUS.PARSE_SUCCESS, result.status());
            assertReadThrough(client, 1024 * 1024);
        }
    }

    @Test
    public void embeddedDocumentsStreamOutWhileTheBytesStreamIn(@TempDir Path tmp)
            throws Exception {
        try (PipesClient client = client(tmp, PluginsTestHelper.DEFAULT_TEMPLATE_NAME);
                InputStream xml = StreamedBytesTest.class.getResourceAsStream(
                        "/test-documents/mock-embedded.xml")) {
            List<Metadata> streamed = new ArrayList<>();
            PipesResult result = client.process(tuple("mock-embedded.xml", xml, streamed::add));

            assertEquals(PipesResult.RESULT_STATUS.PARSE_SUCCESS, result.status());
            assertEquals(1, result.emitData().getMetadataList().size());
            assertEquals("Nikolai Lobachevsky",
                    result.emitData().getMetadataList().get(0).get("author"));
            assertEquals(4, streamed.size());
            for (Metadata embedded : streamed) {
                assertEquals("embeddedAuthor", embedded.get("author"));
            }
        }
    }

    private static void assertFailsTheParse(PipesClient client, Source source, String reason)
            throws Exception {
        PipesResult result = client.process(tuple("cut.txt", source, null));

        assertNotEquals(PipesResult.RESULT_STATUS.PARSE_SUCCESS, result.status());
        String trace = result.emitData().getMetadataList().get(0)
                .get(TikaCoreProperties.CONTAINER_EXCEPTION);
        assertTrue(trace != null && trace.contains(reason), result.status() + ": " + trace);
        assertEquals(0, source.readsAfterEnd, "the source was read again after it failed");
        assertReadThrough(client, 1024 * 1024);
    }

    private static void assertReadThrough(PipesClient client, long size) throws Exception {
        Source text = new Source(size, -1);
        PipesResult result = client.process(tuple("big.txt", text, null));

        assertEquals(PipesResult.RESULT_STATUS.PARSE_SUCCESS, result.status());
        assertEquals(size, text.served);
        assertEquals(0, text.readsAfterEnd, "the source was read again after its end");
        String content = result.emitData().getMetadataList().get(0)
                .get(TikaCoreProperties.TIKA_CONTENT);
        assertTrue(content.contains("line 0000000"));
        assertTrue(content.contains(line(size / LINE - 1).trim()), "the last line is missing");
    }

    /**
     * A client without the template's digester: a digest reads the whole document before
     * the parse starts, so it would read every stream through.
     */
    private static PipesClient client(Path tmp, String template) throws Exception {
        Path config = PluginsTestHelper.getFileSystemFetcherConfig(template,
                tmp, tmp.resolve("input"), tmp.resolve("output"), false);
        ObjectMapper mapper = new ObjectMapper();
        ObjectNode root = (ObjectNode) mapper.readTree(config.toFile());
        ((ObjectNode) root.get("parse-context")).remove("commons-digester-factory");
        mapper.writeValue(config.toFile(), root);
        return new PipesClient(PipesConfig.load(TikaJsonConfig.load(config)), config);
    }

    private static FetchEmitTuple tuple(String name, InputStream content,
                                        EmbeddedResultListener listener) {
        ParseContext parseContext = new ParseContext();
        parseContext.set(ParseMode.class, ParseMode.RMETA);
        parseContext.set(EmitStrategyConfig.class,
                new EmitStrategyConfig(EmitStrategy.PASSBACK_ALL));
        parseContext.set(StreamedBytes.class, new StreamedBytes(content));
        if (listener != null) {
            parseContext.set(EmbeddedResultListener.class, listener);
        }
        return new FetchEmitTuple(name, new FetchKey(BytesFetcher.FETCHER_ID, name),
                new EmitKey(), new Metadata(), parseContext,
                FetchEmitTuple.ON_PARSE_EXCEPTION.EMIT);
    }

    private static String line(long n) {
        return String.format(Locale.ROOT, "line %07d\n", n);
    }

    /**
     * {@code size} bytes of numbered lines, made as they are read; calls {@link #fail()} once
     * {@code failAt} bytes are served, if that is not negative.
     */
    private static class Source extends InputStream {
        private final long size;
        private final long failAt;
        private boolean over;
        long served;
        /** Reads made after the end or a failure was answered. */
        int readsAfterEnd;

        Source(long size, long failAt) {
            this.size = size;
            this.failAt = failAt;
        }

        byte at(long pos) {
            return line(pos / LINE).getBytes(US_ASCII)[(int) (pos % LINE)];
        }

        void fail() throws IOException {
            throw new IOException("the upload was cut off");
        }

        @Override
        public int read() throws IOException {
            byte[] one = new byte[1];
            return read(one, 0, 1) < 0 ? -1 : one[0] & 0xFF;
        }

        @Override
        public int read(byte[] b, int off, int len) throws IOException {
            if (over) {
                readsAfterEnd++;
            }
            if (failAt >= 0 && served >= failAt) {
                over = true;
                fail();
            }
            if (served >= size) {
                over = true;
                return -1;
            }
            int n = (int) Math.min(len, size - served);
            if (failAt >= 0) {
                n = (int) Math.min(n, failAt - served);
            }
            for (int i = 0; i < n; i++) {
                b[off + i] = at(served + i);
            }
            served += n;
            return n;
        }
    }
}
