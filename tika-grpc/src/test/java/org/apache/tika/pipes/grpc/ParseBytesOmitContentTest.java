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

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.google.protobuf.ByteString;
import io.grpc.ManagedChannel;
import io.grpc.Server;
import io.grpc.inprocess.InProcessChannelBuilder;
import io.grpc.inprocess.InProcessServerBuilder;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.mockito.Mockito;

import org.apache.tika.grpc.v2.Document;
import org.apache.tika.grpc.v2.MetadataField;
import org.apache.tika.grpc.v2.ParseBytesRequest;
import org.apache.tika.grpc.v2.ParseStatus;
import org.apache.tika.grpc.v2.TikaV2ServiceGrpc;
import org.apache.tika.metadata.TikaCoreProperties;
import org.apache.tika.serialization.config.JsonConfigHelper;

/**
 * A metadata filter in the worker derives a field from the extracted text. ParseBytes returns
 * that field, and the worker's reply to the server carries no text.
 */
public class ParseBytesOmitContentTest {

    private static final ObjectMapper OBJECT_MAPPER = new ObjectMapper();

    private static final String DERIVED_FIELD = "test:first-match";

    private static final String HTML =
            "<html><head><title>Omit</title></head>"
                    + "<body>ordinary words in the body</body></html>";

    @Test
    public void aFieldDerivedFromTheTextArrivesWithoutTheText(@TempDir Path tempDir)
            throws Exception {
        Reply reply = parseBytes(config(tempDir, root -> { }), "");

        assertEquals(ParseStatus.Status.STATUS_SUCCESS,
                reply.document().getStatus().getStatus());
        assertEquals(List.of("ordinary words"), strings(reply.document(), DERIVED_FIELD),
                "the filter must have read the text in the worker");
        assertFalse(carriesText(reply.worker()),
                "the worker's reply must not carry the extracted text");
    }

    /** The option ParseBytes sets replaces the one a request sends in parse_context_json. */
    @Test
    public void aRequestCannotTurnTheOptionOff(@TempDir Path tempDir) throws Exception {
        Reply reply = parseBytes(
                config(tempDir, root -> root.putObject("grpc").put("allowPerRequestConfig", true)),
                "{\"omit-content-config\":{\"enabled\":false}}");

        assertEquals(ParseStatus.Status.STATUS_SUCCESS,
                reply.document().getStatus().getStatus());
        assertFalse(carriesText(reply.worker()));
    }

    /** The Document ParseBytes returned and the worker's reply it was built from. */
    private record Reply(Document document, TikaGrpcServerImpl.FetchParseOutcome worker) {
    }

    /** fields() merges every entry of the worker's reply. */
    private static boolean carriesText(TikaGrpcServerImpl.FetchParseOutcome workerReply) {
        return workerReply.fields().containsKey(TikaCoreProperties.TIKA_CONTENT.getName());
    }

    /** Sends the document to a server loaded from {@code config}. */
    private static Reply parseBytes(Path config, String parseContextJson) throws Exception {
        TikaGrpcServerImpl real = new TikaGrpcServerImpl(config.toAbsolutePath().toString());
        TikaGrpcServerImpl serviceImpl = Mockito.spy(real);
        AtomicReference<TikaGrpcServerImpl.FetchParseOutcome> workerReply =
                new AtomicReference<>();
        Mockito.doAnswer(invocation -> {
            workerReply.set(
                    (TikaGrpcServerImpl.FetchParseOutcome) invocation.callRealMethod());
            return workerReply.get();
        }).when(serviceImpl).executeTuple(Mockito.any(), Mockito.anyLong(), Mockito.any());

        String serverName = InProcessServerBuilder.generateName();
        Server server = InProcessServerBuilder.forName(serverName).directExecutor()
                .addService(new TikaGrpcV2ServerImpl(serviceImpl))
                .build().start();
        ManagedChannel channel = InProcessChannelBuilder.forName(serverName)
                .directExecutor().build();
        try {
            Document document = TikaV2ServiceGrpc.newBlockingStub(channel)
                    .parseBytes(ParseBytesRequest.newBuilder()
                            .setContent(ByteString.copyFromUtf8(HTML))
                            .setResourceName("omit.html")
                            .setParseContextJson(parseContextJson)
                            .build()).getDocument();
            return new Reply(document, workerReply.get());
        } finally {
            channel.shutdownNow();
            channel.awaitTermination(10, TimeUnit.SECONDS);
            server.shutdownNow();
            server.awaitTermination(10, TimeUnit.SECONDS);
            real.postShutdown();
        }
    }

    private static Path config(Path tempDir, Consumer<ObjectNode> editConfig)
            throws Exception {
        Path base = tempDir.resolve("tika-config-omit-base.json");
        Map<String, Object> replacements = new HashMap<>();
        replacements.put("JAVA_PATH", Paths.get(System.getProperty("java.home"), "bin", "java"));
        replacements.put("FETCHER_BASE_PATH", tempDir.toAbsolutePath());
        replacements.put("PLUGIN_ROOTS", Paths.get("target").toAbsolutePath().resolve("plugins"));
        JsonConfigHelper.writeConfigFromResource("/tika-pipes-test-config.json",
                ParseBytesOmitContentTest.class, replacements, base);

        ObjectNode root = (ObjectNode) OBJECT_MAPPER.readTree(base.toFile());
        root.putArray("metadata-filters").addObject()
                .putObject("capture-group-metadata-filter")
                .put("sourceField", TikaCoreProperties.TIKA_CONTENT.getName())
                .put("targetField", DERIVED_FIELD)
                .put("regex", "(ordinary words)");
        editConfig.accept(root);

        Path config = tempDir.resolve("tika-config-omit.json");
        Files.writeString(config,
                OBJECT_MAPPER.writerWithDefaultPrettyPrinter().writeValueAsString(root),
                StandardCharsets.UTF_8);
        return config;
    }

    private static List<String> strings(Document document, String key) {
        for (MetadataField field : document.getExtraList()) {
            if (field.getKey().equals(key)) {
                return field.getValue().getStrings().getValuesList();
            }
        }
        return List.of();
    }
}
