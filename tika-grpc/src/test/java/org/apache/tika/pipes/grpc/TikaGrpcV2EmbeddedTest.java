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
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import com.google.protobuf.ByteString;
import io.grpc.ManagedChannel;
import io.grpc.Server;
import io.grpc.inprocess.InProcessChannelBuilder;
import io.grpc.inprocess.InProcessServerBuilder;
import io.grpc.stub.StreamObserver;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import org.apache.tika.grpc.v2.Document;
import org.apache.tika.grpc.v2.EmbeddedDocument;
import org.apache.tika.grpc.v2.FetchAndParseRequest;
import org.apache.tika.grpc.v2.MetadataField;
import org.apache.tika.grpc.v2.ParseBytesHeader;
import org.apache.tika.grpc.v2.ParseBytesRequest;
import org.apache.tika.grpc.v2.ParseBytesStreamRequest;
import org.apache.tika.grpc.v2.ParseBytesStreamResponse;
import org.apache.tika.grpc.v2.ParseStatus;
import org.apache.tika.grpc.v2.TikaV2ServiceGrpc;
import org.apache.tika.serialization.config.JsonConfigHelper;

/**
 * A v2 Document lists the documents found inside it, typed like the container, and
 * ParseBytesStream streams the content up and the embedded documents back, then the
 * Document.
 */
public class TikaGrpcV2EmbeddedTest {

    @TempDir
    static Path tempDir;

    private static Path config;

    @BeforeAll
    static void init() throws Exception {
        Map<String, Object> replacements = new HashMap<>();
        replacements.put("JAVA_PATH", Paths.get(System.getProperty("java.home"), "bin", "java"));
        replacements.put("FETCHER_BASE_PATH",
                Paths.get("src", "test", "resources", "test-files").toAbsolutePath());
        replacements.put("PLUGIN_ROOTS", Paths.get("target").toAbsolutePath().resolve("plugins"));
        config = tempDir.resolve("tika-config-embedded.json");
        JsonConfigHelper.writeConfigFromResource("/tika-pipes-test-config.json",
                TikaGrpcV2EmbeddedTest.class, replacements, config);
    }

    @Test
    void aWarcsRecordsAreItsEmbeddedDocumentsOnBothRpcs() throws Exception {
        String serverName = InProcessServerBuilder.generateName();
        TikaGrpcServerImpl impl = new TikaGrpcServerImpl(config.toAbsolutePath().toString());
        Server server = InProcessServerBuilder.forName(serverName).directExecutor()
                .addService(impl).addService(new TikaGrpcV2ServerImpl(impl)).build().start();
        ManagedChannel channel = InProcessChannelBuilder.forName(serverName).directExecutor()
                .build();
        try {
            TikaV2ServiceGrpc.TikaV2ServiceBlockingStub v2 =
                    TikaV2ServiceGrpc.newBlockingStub(channel);
            ByteString warc = ByteString.copyFrom(Files.readAllBytes(
                    Paths.get("src", "test", "resources", "test-files",
                            "testWARC_multiple.warc.gz")));

            Document viaBytes = v2.parseBytes(ParseBytesRequest.newBuilder()
                    .setContent(warc).setResourceName("testWARC_multiple.warc.gz")
                    .build()).getDocument();
            Document viaFetch = v2.fetchAndParse(FetchAndParseRequest.newBuilder()
                    .setFetcherId("nick1.is.cool.super-fs").setFetchKey("testWARC_multiple.warc.gz")
                    .build()).getDocument();

            for (Document document : List.of(viaBytes, viaFetch)) {
                assertEquals(ParseStatus.Status.STATUS_SUCCESS,
                        document.getStatus().getStatus(), document.getStatus().toString());
                assertEquals("application/warc+gz", document.getContentType());
                List<EmbeddedDocument> embedded = document.getEmbeddedList();
                // two response records; the first page was stored gzipped, so it has a
                // child: the page itself
                assertEquals(3, embedded.size(), embedded.toString());
                for (EmbeddedDocument child : embedded) {
                    assertTrue(child.getPath().startsWith("/"), child.getPath());
                    assertEquals(ParseStatus.Status.STATUS_SUCCESS,
                            child.getStatus().getStatus());
                    assertTrue(child.getStatus().getParsersUsedCount() > 0);
                    assertTrue(child.getExtraList().stream().noneMatch(f ->
                            f.getKey().equals("tk:embedded-resource-path")));
                }
                EmbeddedDocument page = embedded.stream()
                        .filter(e -> e.getContentType().startsWith("text/html"))
                        .findFirst().orElseThrow();
                assertTrue(page.getOrigin().getParser().endsWith("JSoupParser"),
                        page.getOrigin().getParser());
                assertTrue(page.getMetadata().getTitle().contains("Russell County"),
                        page.getMetadata().getTitle());
                EmbeddedDocument image = embedded.stream()
                        .filter(e -> e.getContentType().equals("image/jpeg"))
                        .findFirst().orElseThrow();
                MetadataField width = image.getExtraList().stream()
                        .filter(f -> f.getKey().equals("tiff:ImageWidth"))
                        .findFirst().orElseThrow();
                assertTrue(width.getValue().hasIntegers(), width.toString());
            }
            assertEquals(paths(viaBytes), paths(viaFetch));

            // the same bytes, streamed up in small chunks: each embedded document comes back
            // on its own, then the Document
            List<ParseBytesStreamResponse> parts = stream(
                    TikaV2ServiceGrpc.newStub(channel), warc, 1000);
            int count = viaBytes.getEmbeddedCount();
            assertEquals(count + 1, parts.size());
            for (int i = 0; i < count; i++) {
                assertEquals(viaBytes.getEmbedded(i).getPath(),
                        parts.get(i).getEmbedded().getPath());
                assertEquals("warc-1", parts.get(i).getCorrelationId());
            }
            Document streamed = parts.get(count).getDocument();
            assertEquals("warc-1", parts.get(count).getCorrelationId());
            assertEquals(0, streamed.getEmbeddedCount());
            assertEquals(viaBytes.getOrigin().getSha256(), streamed.getOrigin().getSha256());
            assertEquals(viaBytes.getOrigin().getByteSize(), streamed.getOrigin().getByteSize());
            assertEquals(viaBytes.getContentType(), streamed.getContentType());
        } finally {
            channel.shutdownNow();
            channel.awaitTermination(10, TimeUnit.SECONDS);
            server.shutdownNow();
            server.awaitTermination(10, TimeUnit.SECONDS);
            impl.postShutdown();
        }
    }

    private static List<ParseBytesStreamResponse> stream(TikaV2ServiceGrpc.TikaV2ServiceStub stub,
                                                         ByteString content, int chunkBytes)
            throws Exception {
        List<ParseBytesStreamResponse> parts = new ArrayList<>();
        CountDownLatch done = new CountDownLatch(1);
        Throwable[] failure = new Throwable[1];
        StreamObserver<ParseBytesStreamRequest> requests = stub.parseBytesStream(
                new StreamObserver<>() {
                    @Override
                    public void onNext(ParseBytesStreamResponse part) {
                        parts.add(part);
                    }

                    @Override
                    public void onError(Throwable t) {
                        failure[0] = t;
                        done.countDown();
                    }

                    @Override
                    public void onCompleted() {
                        done.countDown();
                    }
                });
        requests.onNext(ParseBytesStreamRequest.newBuilder().setHeader(ParseBytesHeader
                .newBuilder().setCorrelationId("warc-1")
                .setResourceName("testWARC_multiple.warc.gz")).build());
        for (int i = 0; i < content.size(); i += chunkBytes) {
            requests.onNext(ParseBytesStreamRequest.newBuilder()
                    .setChunk(content.substring(i, Math.min(content.size(), i + chunkBytes)))
                    .build());
        }
        requests.onCompleted();
        assertTrue(done.await(60, TimeUnit.SECONDS));
        if (failure[0] != null) {
            throw new AssertionError(failure[0]);
        }
        return parts;
    }

    private static List<String> paths(Document document) {
        return document.getEmbeddedList().stream().map(EmbeddedDocument::getPath).toList();
    }
}
