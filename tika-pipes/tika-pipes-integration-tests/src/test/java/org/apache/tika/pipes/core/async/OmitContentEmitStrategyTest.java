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
package org.apache.tika.pipes.core.async;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.BufferedReader;
import java.io.File;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.function.Consumer;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import org.apache.tika.metadata.Metadata;
import org.apache.tika.metadata.TikaCoreProperties;
import org.apache.tika.pipes.api.FetchEmitTuple;
import org.apache.tika.pipes.api.emitter.EmitKey;
import org.apache.tika.pipes.api.fetcher.FetchKey;
import org.apache.tika.pipes.api.pipesiterator.PipesIterator;
import org.apache.tika.pipes.core.PluginsTestHelper;
import org.apache.tika.serialization.JsonMetadataList;

/** What the emitter receives under each emit strategy when {@code omit-content-config} is set. */
public class OmitContentEmitStrategyTest {

    private static final String CREATOR = "Nikolai Lobachevsky";

    private static final String DOCUMENT = "<?xml version=\"1.0\" encoding=\"UTF-8\" ?><mock>"
            + "<metadata action=\"add\" name=\"dc:creator\">" + CREATOR + "</metadata>"
            + "<write element=\"p\">main_content</write></mock>";

    /**
     * Under DYNAMIC the option has no effect: the emitter receives the same metadata, text
     * included, whether the worker emits the result or passes it back for the parent to emit.
     */
    @Test
    public void dynamicEmitsTheSameMetadataOnBothPaths(@TempDir Path tmpDir) throws Exception {
        // Every result is at least 1 byte, so the worker emits it.
        List<Metadata> emittedByWorker = emit(tmpDir.resolve("worker"), config -> {
            dynamicThreshold(config, 1);
            omitContent(config);
        });
        // No result of this document reaches 1 MB, so it is passed back and the parent emits it.
        List<Metadata> emittedByParent = emit(tmpDir.resolve("parent"), config -> {
            dynamicThreshold(config, 1_000_000);
            omitContent(config);
        });

        assertTrue(emittedByWorker.get(0).get(TikaCoreProperties.TIKA_CONTENT)
                .contains("main_content"));
        assertEquals(emittedByWorker, emittedByParent);
    }

    /** Under PASSBACK_ALL the parent emits what the worker passed back, so the text is absent. */
    @Test
    public void passbackAllEmitsWithoutTheText(@TempDir Path tmpDir) throws Exception {
        List<Metadata> withOption = emit(tmpDir.resolve("with"), config -> {
            passbackAll(config);
            omitContent(config);
        });
        List<Metadata> withoutOption = emit(tmpDir.resolve("without"),
                OmitContentEmitStrategyTest::passbackAll);

        assertNull(withOption.get(0).get(TikaCoreProperties.TIKA_CONTENT));
        assertEquals(CREATOR, withOption.get(0).get("dc:creator"));
        assertTrue(withoutOption.get(0).get(TikaCoreProperties.TIKA_CONTENT)
                .contains("main_content"));
    }

    /**
     * The worker emits a CONTENT_ONLY result itself, under PASSBACK_ALL too, so the option does
     * not apply: the emitter receives the text.
     */
    @Test
    public void passbackAllKeepsTheTextOfAContentOnlyEmit(@TempDir Path tmpDir) throws Exception {
        Path emitted = emittedFile(tmpDir, config -> {
            passbackAll(config);
            contentOnly(config);
            omitContent(config);
        });

        assertTrue(Files.readString(emitted, StandardCharsets.UTF_8).contains("main_content"));
    }

    private static void dynamicThreshold(ObjectNode config, long thresholdBytes) {
        ((ObjectNode) config.get("pipes").get("emitStrategy")).put("thresholdBytes", thresholdBytes);
    }

    private static void passbackAll(ObjectNode config) {
        ((ObjectNode) config.get("pipes")).putObject("emitStrategy").put("type", "PASSBACK_ALL");
    }

    private static void contentOnly(ObjectNode config) {
        ((ObjectNode) config.get("pipes")).put("parseMode", "CONTENT_ONLY");
    }

    private static void omitContent(ObjectNode config) {
        ((ObjectNode) config.get("parse-context")).putObject("omit-content-config");
    }

    /** Runs the document through an AsyncProcessor and returns the metadata the emitter wrote. */
    private static List<Metadata> emit(Path dir, Consumer<ObjectNode> editConfig) throws Exception {
        List<Metadata> metadataList;
        try (BufferedReader reader = Files.newBufferedReader(emittedFile(dir, editConfig))) {
            metadataList = JsonMetadataList.fromJson(reader);
        }
        for (Metadata metadata : metadataList) {
            metadata.remove(TikaCoreProperties.PARSE_TIME_MILLIS.getName());
        }
        return metadataList;
    }

    /** Runs the document through an AsyncProcessor and returns the one file the emitter wrote. */
    private static Path emittedFile(Path dir, Consumer<ObjectNode> editConfig) throws Exception {
        Path configDir = Files.createDirectories(dir.resolve("config"));
        Path inputDir = Files.createDirectories(dir.resolve("input"));
        Path outputDir = Files.createDirectories(dir.resolve("output"));
        Files.writeString(inputDir.resolve("doc.xml"), DOCUMENT, StandardCharsets.UTF_8);

        Path config = PluginsTestHelper.getFileSystemFetcherConfig(configDir, inputDir,
                outputDir, false);
        ObjectMapper mapper = new ObjectMapper();
        ObjectNode root = (ObjectNode) mapper.readTree(config.toFile());
        editConfig.accept(root);
        mapper.writeValue(config.toFile(), root);

        AsyncProcessor processor = AsyncProcessor.load(config);
        processor.offer(new FetchEmitTuple("doc", new FetchKey("fsf", "doc.xml"),
                new EmitKey("fse", "doc"), new Metadata()), 1000);
        processor.offer(PipesIterator.COMPLETED_SEMAPHORE, 1000);
        while (processor.checkActive()) {
            Thread.sleep(100);
        }
        processor.close();

        File[] emitted = outputDir.toFile().listFiles();
        assertEquals(1, emitted.length, "one document in, one file out");
        return emitted[0].toPath();
    }
}
