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
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.junit.jupiter.api.Test;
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
            assertTrue(zeros.served < 4 * 1024 * 1024, "the worker asked for "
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

    private static void assertReadThrough(PipesClient client, long size) throws Exception {
        Source text = new Source(size, -1);
        PipesResult result = client.process(tuple("big.txt", text, null));

        assertEquals(PipesResult.RESULT_STATUS.PARSE_SUCCESS, result.status());
        assertEquals(size, text.served);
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
     * {@code size} bytes of numbered lines, made as they are read; fails once
     * {@code failAt} bytes are served, if that is not negative.
     */
    private static class Source extends InputStream {
        private final long size;
        private final long failAt;
        long served;

        Source(long size, long failAt) {
            this.size = size;
            this.failAt = failAt;
        }

        byte at(long pos) {
            return line(pos / LINE).getBytes(US_ASCII)[(int) (pos % LINE)];
        }

        @Override
        public int read() throws IOException {
            byte[] one = new byte[1];
            return read(one, 0, 1) < 0 ? -1 : one[0] & 0xFF;
        }

        @Override
        public int read(byte[] b, int off, int len) throws IOException {
            if (failAt >= 0 && served >= failAt) {
                throw new IOException("the upload was cut off");
            }
            if (served >= size) {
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
