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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.google.protobuf.ByteString;
import io.grpc.ManagedChannel;
import io.grpc.Server;
import io.grpc.inprocess.InProcessChannelBuilder;
import io.grpc.inprocess.InProcessServerBuilder;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import org.apache.tika.grpc.v2.Document;
import org.apache.tika.grpc.v2.FetchAndParseRequest;
import org.apache.tika.grpc.v2.ParseBytesRequest;
import org.apache.tika.grpc.v2.ParseStatus;
import org.apache.tika.grpc.v2.TikaV2ServiceGrpc;
import org.apache.tika.metadata.TikaCoreProperties;
import org.apache.tika.pipes.core.EmitStrategyConfig;
import org.apache.tika.pipes.grpc.proto.TikaGrpc;
import org.apache.tika.serialization.config.JsonConfigHelper;

/**
 * The v2 Document has no field for the extracted text, so the worker does not build it unless
 * something in the worker reads it. The worker records {@code tk:content-handler-type} beside a
 * text it built, so a Document without that key comes from a parse that built none.
 */
class TikaGrpcV2OmitContentTest {

    private static final String FETCHER_ID = "nick1.is.cool.super-fs";
    private static final String HANDLER_TYPE =
            TikaCoreProperties.TIKA_CONTENT_HANDLER_TYPE.getName();
    private static final String TEXT = "invoice 4711 from the wood shop";

    @TempDir
    static Path tempDir;

    private static TikaGrpcServerImpl service;
    private static Server server;
    private static ManagedChannel channel;

    @BeforeAll
    static void start() throws Exception {
        Files.writeString(tempDir.resolve("short.txt"), TEXT);
        Files.writeString(tempDir.resolve("long.txt"),
                "word ".repeat((int) EmitStrategyConfig.DEFAULT_DIRECT_EMIT_THRESHOLD_BYTES));

        service = new TikaGrpcServerImpl(config().toString());
        String name = InProcessServerBuilder.generateName();
        server = InProcessServerBuilder.forName(name).directExecutor().addService(service)
                .addService(new TikaGrpcV2ServerImpl(service)).build().start();
        channel = InProcessChannelBuilder.forName(name).directExecutor().build();
    }

    private static Path config() throws Exception {
        Map<String, Object> replacements = new HashMap<>();
        replacements.put("JAVA_PATH", Paths.get(System.getProperty("java.home"), "bin", "java"));
        replacements.put("FETCHER_BASE_PATH", tempDir);
        replacements.put("PLUGIN_ROOTS", Paths.get("target").toAbsolutePath().resolve("plugins"));
        Path config = tempDir.resolve("tika-config.json");
        JsonConfigHelper.writeConfigFromResource("/tika-pipes-test-config.json",
                TikaGrpcV2OmitContentTest.class, replacements, config);

        ObjectMapper mapper = new ObjectMapper();
        ObjectNode root = (ObjectNode) mapper.readTree(config.toFile());
        root.putObject("grpc").put("allowPerRequestConfig", true);
        ((ObjectNode) root.get("pipes")).putObject("emitStrategy").put("type", "DYNAMIC");
        mapper.writeValue(config.toFile(), root);
        return config;
    }

    @AfterAll
    static void stop() throws Exception {
        channel.shutdownNow().awaitTermination(10, TimeUnit.SECONDS);
        server.shutdownNow().awaitTermination(10, TimeUnit.SECONDS);
        service.shutdown();
        service.postShutdown();
    }

    @Test
    void theWorkerBuildsNoTextForV2() {
        Map<String, String> v1 = TikaGrpc.newBlockingStub(channel).fetchAndParse(
                org.apache.tika.pipes.grpc.proto.FetchAndParseRequest.newBuilder()
                        .setFetcherId(FETCHER_ID).setFetchKey("short.txt").build()).getFieldsMap();
        assertEquals(TEXT, v1.get(TikaCoreProperties.TIKA_CONTENT.getName()).trim());
        assertTrue(v1.containsKey(HANDLER_TYPE), "v1 returns the text, so the worker built it");

        assertFalse(extra(fetch("short.txt", "")).containsKey(HANDLER_TYPE));
        assertFalse(extra(parseBytes()).containsKey(HANDLER_TYPE));
    }

    @Test
    void aMetadataFilterStillReadsTheText() {
        Document document = fetch("short.txt",
                "{\"metadata-filters\": [{\"capture-group-metadata-filter\": {"
                        + "\"sourceField\": \"tk:content\", \"targetField\": \"invoice\","
                        + "\"regex\": \"invoice ([0-9]+)\"}}]}");
        assertEquals("4711", extra(document).get("invoice"));
    }

    @Test
    void theWriteLimitStillEndsTheParse() {
        Document document = fetch("short.txt", "{\"basic-content-handler-factory\": "
                + "{\"type\": \"TEXT\", \"writeLimit\": 10}}");
        assertEquals("true",
                extra(document).get(TikaCoreProperties.WRITE_LIMIT_REACHED.getName()));
    }

    /**
     * DYNAMIC lets the worker emit a result over its threshold itself. A v2 request names no
     * emitter, so such a result would be lost.
     */
    @Test
    void aLongTextIsAnsweredUnderTheDynamicStrategy() {
        assertEquals(ParseStatus.Status.STATUS_SUCCESS,
                fetch("long.txt", "").getStatus().getStatus());
    }

    private static Document fetch(String fetchKey, String parseContextJson) {
        return TikaV2ServiceGrpc.newBlockingStub(channel).fetchAndParse(FetchAndParseRequest
                .newBuilder().setFetcherId(FETCHER_ID).setFetchKey(fetchKey)
                .setParseContextJson(parseContextJson).build()).getDocument();
    }

    private static Document parseBytes() {
        return TikaV2ServiceGrpc.newBlockingStub(channel).parseBytes(ParseBytesRequest
                .newBuilder().setContent(ByteString.copyFromUtf8(TEXT)).build()).getDocument();
    }

    private static Map<String, String> extra(Document document) {
        assertEquals(ParseStatus.Status.STATUS_SUCCESS, document.getStatus().getStatus());
        Map<String, String> extra = new HashMap<>();
        document.getExtraList().forEach(field -> extra.put(field.getKey(),
                switch (field.getValue().getValuesCase()) {
                    case STRINGS -> field.getValue().getStrings().getValues(0);
                    case BOOLEANS -> String.valueOf(field.getValue().getBooleans().getValues(0));
                    default -> field.getValue().toString();
                }));
        assertFalse(extra.isEmpty());
        return extra;
    }
}
