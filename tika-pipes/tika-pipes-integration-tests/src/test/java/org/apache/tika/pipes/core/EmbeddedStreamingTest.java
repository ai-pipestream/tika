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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.stream.Collectors;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import org.apache.tika.config.loader.TikaJsonConfig;
import org.apache.tika.metadata.Metadata;
import org.apache.tika.metadata.TikaCoreProperties;
import org.apache.tika.parser.ParseContext;
import org.apache.tika.pipes.api.FetchEmitTuple;
import org.apache.tika.pipes.api.ParseMode;
import org.apache.tika.pipes.api.PipesResult;
import org.apache.tika.pipes.api.emitter.EmitKey;
import org.apache.tika.pipes.api.fetcher.FetchKey;

/** Embedded documents sent one at a time to an {@link EmbeddedResultListener}. */
public class EmbeddedStreamingTest {

    private static final String FETCHER_NAME = "fsf";
    private static final String FOUR_EMBEDDED = "mock-embedded.xml";
    private static final String SLOW = "mock-embedded-slow.xml";

    @Test
    public void streamedDocumentsMatchTheListAndTheResultKeepsOnlyTheContainer(
            @TempDir Path tmp) throws Exception {
        try (PipesClient client = client(tmp, FOUR_EMBEDDED)) {
            PipesResult whole = client.process(tuple(FOUR_EMBEDDED, null));
            List<Metadata> streamed = new ArrayList<>();
            PipesResult result = client.process(tuple(FOUR_EMBEDDED, streamed::add));

            assertEquals(PipesResult.RESULT_STATUS.PARSE_SUCCESS, result.status());
            List<Metadata> list = result.emitData().getMetadataList();
            assertEquals(1, list.size(), "the container only");
            assertEquals("Nikolai Lobachevsky", list.get(0).get("author"));

            List<Metadata> expected = whole.emitData().getMetadataList();
            assertEquals(5, expected.size());
            assertEquals(paths(expected.subList(1, 5)), paths(streamed));
            assertEquals(finalPaths(expected.subList(1, 5)), finalPaths(streamed));
            for (Metadata embedded : streamed) {
                assertEquals("embeddedAuthor", embedded.get("author"));
                assertTrue(embedded.get(TikaCoreProperties.TIKA_CONTENT)
                        .contains("some_embedded_content"));
            }
        }
    }

    @Test
    public void theFirstDocumentArrivesWhileTheParseIsStillRunning(@TempDir Path tmp)
            throws Exception {
        try (PipesClient client = client(tmp, SLOW)) {
            long start = System.nanoTime();
            List<Long> arrivals = new ArrayList<>();
            List<Metadata> streamed = new ArrayList<>();
            PipesResult result = client.process(tuple(SLOW, embedded -> {
                arrivals.add(System.nanoTime());
                streamed.add(embedded);
            }));
            long end = System.nanoTime();

            assertEquals(PipesResult.RESULT_STATUS.PARSE_SUCCESS, result.status());
            assertEquals(List.of("first", "second"), streamed.stream()
                    .map(m -> m.get("author")).collect(Collectors.toList()));
            long firstBeforeEndMillis = (end - arrivals.get(0)) / 1_000_000L;
            assertTrue(firstBeforeEndMillis >= 1500, "the first document should arrive before "
                    + "the 2 s pause, not with the result; it came " + firstBeforeEndMillis
                    + " ms before the end (" + (end - start) / 1_000_000L + " ms in all)");
        }
    }

    @Test
    public void aSlowListenerHoldsTheParseBackWithoutLosingDocuments(@TempDir Path tmp)
            throws Exception {
        try (PipesClient client = client(tmp, FOUR_EMBEDDED)) {
            List<Metadata> streamed = new ArrayList<>();
            PipesResult result = client.process(tuple(FOUR_EMBEDDED, embedded -> {
                Thread.sleep(300);
                streamed.add(embedded);
            }));

            assertEquals(PipesResult.RESULT_STATUS.PARSE_SUCCESS, result.status());
            assertEquals(4, streamed.size());
            // the client is still usable afterwards
            List<Metadata> again = new ArrayList<>();
            assertEquals(PipesResult.RESULT_STATUS.PARSE_SUCCESS,
                    client.process(tuple(FOUR_EMBEDDED, again::add)).status());
            assertEquals(4, again.size());
        }
    }

    @Test
    public void aListenerThatThrowsLosesItsDocumentNotTheParse(@TempDir Path tmp)
            throws Exception {
        try (PipesClient client = client(tmp, FOUR_EMBEDDED)) {
            List<Metadata> streamed = new ArrayList<>();
            PipesResult result = client.process(tuple(FOUR_EMBEDDED, embedded -> {
                if (streamed.isEmpty()) {
                    streamed.add(embedded);
                    throw new IllegalStateException("listener failure");
                }
                streamed.add(embedded);
            }));

            assertEquals(PipesResult.RESULT_STATUS.PARSE_SUCCESS, result.status());
            assertEquals(4, streamed.size());
        }
    }

    @Test
    public void theSharedServerStreamsToo(@TempDir Path tmp) throws Exception {
        try (PipesClient client = client(tmp, SLOW, "tika-config-shared-server.json")) {
            long[] firstAt = new long[1];
            List<Metadata> streamed = new ArrayList<>();
            PipesResult result = client.process(tuple(SLOW, embedded -> {
                if (streamed.isEmpty()) {
                    firstAt[0] = System.nanoTime();
                }
                streamed.add(embedded);
            }));
            long end = System.nanoTime();

            assertEquals(PipesResult.RESULT_STATUS.PARSE_SUCCESS, result.status());
            assertEquals(1, result.emitData().getMetadataList().size());
            assertEquals(2, streamed.size());
            assertTrue((end - firstAt[0]) / 1_000_000L >= 1500,
                    "the first document should arrive before the pause");
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {PluginsTestHelper.DEFAULT_TEMPLATE_NAME,
            "tika-config-shared-server.json"})
    public void aParseThatFailsAtItsEndHandsOnEveryDocumentFirst(String template,
            @TempDir Path tmp) throws Exception {
        // more than the worker's queue holds
        List<String> names = new ArrayList<>();
        StringBuilder mock =
                new StringBuilder("<?xml version=\"1.0\" encoding=\"UTF-8\"?><mock>");
        for (int i = 0; i < 40; i++) {
            names.add("/" + i + ".xml");
            mock.append("<embedded filename=\"").append(i)
                    .append(".xml\" content-type=\"application/mock+xml\">")
                    .append("&lt;mock&gt;&lt;/mock&gt;</embedded>");
        }
        mock.append("<throw class=\"java.lang.IllegalStateException\">at the end</throw></mock>");
        String doc = "mock-embedded-then-throw.xml";
        Files.writeString(Files.createDirectories(tmp.resolve("input")).resolve(doc), mock);
        Path config = PluginsTestHelper.getFileSystemFetcherConfig(template,
                tmp, tmp.resolve("input"), tmp.resolve("output"), false);

        try (PipesClient client =
                new PipesClient(PipesConfig.load(TikaJsonConfig.load(config)), config)) {
            List<Metadata> streamed = new ArrayList<>();
            PipesResult result = client.process(tuple(doc, streamed::add));

            assertEquals(PipesResult.RESULT_STATUS.PARSE_SUCCESS_WITH_EXCEPTION, result.status());
            assertEquals(names, paths(streamed));
        }
    }

    private static PipesClient client(Path tmp, String doc) throws Exception {
        return client(tmp, doc, PluginsTestHelper.DEFAULT_TEMPLATE_NAME);
    }

    private static PipesClient client(Path tmp, String doc, String template) throws Exception {
        Path config = PluginsTestHelper.getFileSystemFetcherConfig(template,
                tmp, tmp.resolve("input"), tmp.resolve("output"), false);
        PluginsTestHelper.copyTestFilesToTmpInput(tmp, doc);
        return new PipesClient(PipesConfig.load(TikaJsonConfig.load(config)), config);
    }

    private static FetchEmitTuple tuple(String doc, EmbeddedResultListener listener) {
        ParseContext parseContext = new ParseContext();
        parseContext.set(ParseMode.class, ParseMode.RMETA);
        parseContext.set(EmitStrategyConfig.class,
                new EmitStrategyConfig(EmitStrategy.PASSBACK_ALL));
        if (listener != null) {
            parseContext.set(EmbeddedResultListener.class, listener);
        }
        return new FetchEmitTuple(doc, new FetchKey(FETCHER_NAME, doc), new EmitKey(),
                new Metadata(), parseContext, FetchEmitTuple.ON_PARSE_EXCEPTION.EMIT);
    }

    private static List<String> finalPaths(List<Metadata> list) {
        return list.stream()
                .map(m -> m.get(TikaCoreProperties.FINAL_EMBEDDED_RESOURCE_PATH))
                .collect(Collectors.toList());
    }

    private static List<String> paths(List<Metadata> list) {
        return list.stream().map(m -> m.get(TikaCoreProperties.EMBEDDED_RESOURCE_PATH))
                .collect(Collectors.toList());
    }
}
