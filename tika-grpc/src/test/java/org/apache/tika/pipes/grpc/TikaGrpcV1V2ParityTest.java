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
import static org.junit.jupiter.api.Assertions.fail;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import com.google.protobuf.Timestamp;
import io.grpc.ManagedChannel;
import io.grpc.Server;
import io.grpc.inprocess.InProcessChannelBuilder;
import io.grpc.inprocess.InProcessServerBuilder;
import io.grpc.stub.StreamObserver;
import org.apache.commons.io.FileUtils;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;

import org.apache.tika.digest.DigestDef;
import org.apache.tika.grpc.v2.Document;
import org.apache.tika.grpc.v2.DocumentMetadata;
import org.apache.tika.grpc.v2.EmbeddedDocument;
import org.apache.tika.grpc.v2.FetchAndParseBiDirectionalStreamingRequest;
import org.apache.tika.grpc.v2.FetchAndParseBiDirectionalStreamingResponse;
import org.apache.tika.grpc.v2.FetchAndParseServerSideStreamingRequest;
import org.apache.tika.grpc.v2.MetadataField;
import org.apache.tika.grpc.v2.MetadataValue;
import org.apache.tika.grpc.v2.ParseStatus;
import org.apache.tika.grpc.v2.TikaV2ServiceGrpc;
import org.apache.tika.metadata.HttpHeaders;
import org.apache.tika.metadata.TikaCoreProperties;
import org.apache.tika.pipes.grpc.proto.FetchAndParseReply;
import org.apache.tika.pipes.grpc.proto.FetchAndParseRequest;
import org.apache.tika.pipes.grpc.proto.TikaGrpc;
import org.apache.tika.serialization.config.JsonConfigHelper;
import org.apache.tika.utils.TikaDates;

/**
 * v2 is a typed view of what v1 returns, through real forked workers: every v1 field is in the
 * Document (typed or in {@code extra}) with the same first value, the Document invents no key,
 * and the three v2 FetchAndParse RPCs return the same Document for the same file.
 */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class TikaGrpcV1V2ParityTest {

    private static final String FETCHER_ID = "nick1.is.cool.super-fs";
    private static final List<String> FIXTURES =
            List.of("014760.docx", "017091.docx", "017097.docx", "018367.docx");
    /** Keys whose value differs from one parse of the same file to the next. */
    private static final Set<String> VOLATILE = Set.of("tk:parse-time-millis", "fs:accessed");
    private static final String SHA256_KEY =
            new DigestDef(DigestDef.Algorithm.SHA256, DigestDef.Encoding.HEX).metadataKey();

    private Path config;
    private Path docs;
    private TikaGrpcServerImpl service;
    private Server server;
    private ManagedChannel channel;

    @BeforeAll
    void start() throws Exception {
        Path target = Paths.get("target").toAbsolutePath();
        config = target.resolve("tika-config-parity-" + UUID.randomUUID() + ".json");
        Map<String, Object> replacements = new HashMap<>();
        replacements.put("JAVA_PATH", Paths.get(System.getProperty("java.home"), "bin", "java"));
        replacements.put("FETCHER_BASE_PATH", target);
        replacements.put("PLUGIN_ROOTS", target.resolve("plugins"));
        JsonConfigHelper.writeConfigFromResource("/tika-pipes-test-config.json",
                TikaGrpcV1V2ParityTest.class, replacements, config);

        docs = Files.createDirectories(target.resolve("parity-" + UUID.randomUUID()));
        for (String fixture : FIXTURES) {
            Files.copy(Paths.get("src", "test", "resources", "test-files", fixture),
                    docs.resolve(fixture));
        }
        Files.writeString(docs.resolve("typed.html"), "<html><head><title>Parity</title>"
                + "<meta name=\"author\" content=\"Jane Doe\"/>"
                + "<meta name=\"keywords\" content=\"grpc, typed\"/></head>"
                + "<body>v1 and v2</body></html>", StandardCharsets.UTF_8);

        service = new TikaGrpcServerImpl(config.toString());
        String name = InProcessServerBuilder.generateName();
        server = InProcessServerBuilder.forName(name).directExecutor()
                .addService(service)
                .addService(new TikaGrpcV2ServerImpl(service))
                .build().start();
        channel = InProcessChannelBuilder.forName(name).directExecutor().build();
    }

    @AfterAll
    void stop() throws Exception {
        channel.shutdownNow().awaitTermination(10, TimeUnit.SECONDS);
        server.shutdownNow().awaitTermination(10, TimeUnit.SECONDS);
        service.shutdown();
        service.postShutdown();
        FileUtils.deleteDirectory(docs.toFile());
        Files.deleteIfExists(config);
    }

    private List<String> fetchKeys() {
        List<String> keys = new ArrayList<>();
        for (String fixture : FIXTURES) {
            keys.add(docs.getFileName() + "/" + fixture);
        }
        keys.add(docs.getFileName() + "/typed.html");
        return keys;
    }

    /**
     * v1 folds the container and every embedded document into one map, the last value
     * winning, while the Document is the container alone. So values are compared only for
     * files with no embedded documents; for the others every Document key must still be one
     * v1 sent.
     */
    @Test
    void everyV1FieldIsInTheV2DocumentWithTheSameValue() {
        TikaGrpc.TikaBlockingStub v1 = TikaGrpc.newBlockingStub(channel);
        TikaV2ServiceGrpc.TikaV2ServiceBlockingStub v2 =
                TikaV2ServiceGrpc.newBlockingStub(channel);
        int compared = 0;
        for (String fetchKey : fetchKeys()) {
            FetchAndParseReply v1Reply = v1.fetchAndParse(FetchAndParseRequest.newBuilder()
                    .setFetcherId(FETCHER_ID).setFetchKey(fetchKey).build());
            Document document = v2.fetchAndParse(org.apache.tika.grpc.v2.FetchAndParseRequest
                    .newBuilder().setFetcherId(FETCHER_ID).setFetchKey(fetchKey).build())
                    .getDocument();

            assertEquals("PARSE_SUCCESS", v1Reply.getStatus(), fetchKey);
            assertEquals(ParseStatus.Status.STATUS_SUCCESS, document.getStatus().getStatus(),
                    fetchKey);
            assertEquals(v1Reply.getStatus(), document.getStatus().getPipesStatus(), fetchKey);
            assertTrue(v1Reply.getFieldsCount() > 5, fetchKey + " parsed to almost nothing");

            Map<String, MetadataValue> extra = new LinkedHashMap<>();
            for (MetadataField field : document.getExtraList()) {
                extra.put(field.getKey(), field.getValue());
            }
            for (String key : extra.keySet()) {
                assertTrue(v1Reply.getFieldsMap().containsKey(key),
                        fetchKey + ": v2 has a key v1 never sent: " + key);
            }
            if (v1Reply.getFieldsMap().containsKey(
                    TikaCoreProperties.EMBEDDED_RESOURCE_PATH.getName())) {
                continue;
            }
            compared++;
            for (Map.Entry<String, String> field : v1Reply.getFieldsMap().entrySet()) {
                String key = field.getKey();
                String v1Value = field.getValue().trim();
                if (key.equals(TikaCoreProperties.TIKA_CONTENT.getName()) || v1Value.isEmpty()
                        || VOLATILE.contains(key)) {
                    continue;
                }
                String where = fetchKey + " " + key;
                if (extra.containsKey(key)) {
                    assertSameFirstValue(where, v1Value, extra.get(key));
                } else {
                    assertTypedHome(where, key, v1Value, document);
                }
            }
        }
        assertTrue(compared > 0, "no fixture without embedded documents was compared");
    }

    @Test
    void theThreeV2RpcsReturnTheSameDocument() throws Exception {
        TikaV2ServiceGrpc.TikaV2ServiceBlockingStub blocking =
                TikaV2ServiceGrpc.newBlockingStub(channel);
        List<String> keys = fetchKeys();

        List<Document> unary = new ArrayList<>();
        List<Document> serverStreaming = new ArrayList<>();
        for (String fetchKey : keys) {
            unary.add(stable(blocking.fetchAndParse(org.apache.tika.grpc.v2.FetchAndParseRequest
                    .newBuilder().setFetcherId(FETCHER_ID).setFetchKey(fetchKey).build())
                    .getDocument()));
            blocking.fetchAndParseServerSideStreaming(FetchAndParseServerSideStreamingRequest
                            .newBuilder().setFetcherId(FETCHER_ID).setFetchKey(fetchKey).build())
                    .forEachRemaining(r -> serverStreaming.add(stable(r.getDocument())));
        }

        List<Document> biDi = new ArrayList<>();
        List<Throwable> errors = new ArrayList<>();
        CountDownLatch done = new CountDownLatch(1);
        StreamObserver<FetchAndParseBiDirectionalStreamingRequest> requests =
                TikaV2ServiceGrpc.newStub(channel).fetchAndParseBiDirectionalStreaming(
                        new StreamObserver<>() {
                            @Override
                            public void onNext(FetchAndParseBiDirectionalStreamingResponse r) {
                                biDi.add(stable(r.getDocument()));
                            }

                            @Override
                            public void onError(Throwable t) {
                                errors.add(t);
                                done.countDown();
                            }

                            @Override
                            public void onCompleted() {
                                done.countDown();
                            }
                        });
        for (String fetchKey : keys) {
            requests.onNext(FetchAndParseBiDirectionalStreamingRequest.newBuilder()
                    .setFetcherId(FETCHER_ID).setFetchKey(fetchKey).build());
        }
        requests.onCompleted();
        assertTrue(done.await(2, TimeUnit.MINUTES), "bidi stream did not finish");

        assertEquals(List.of(), errors);
        assertEquals(unary, serverStreaming, "server streaming differs from unary");
        assertEquals(unary, biDi, "bidi streaming differs from unary, or changed the order");
    }

    /** The Document without the fields that depend on when it was built or read. */
    private static Document stable(Document document) {
        Document.Builder builder = document.toBuilder().clearParsedAt().clearExtra();
        builder.getStatusBuilder().clearFetchParseTimeMs();
        for (MetadataField field : document.getExtraList()) {
            if (!VOLATILE.contains(field.getKey())) {
                builder.addExtra(field);
            }
        }
        builder.clearEmbedded();
        for (EmbeddedDocument embedded : document.getEmbeddedList()) {
            EmbeddedDocument.Builder child = embedded.toBuilder().clearExtra();
            for (MetadataField field : embedded.getExtraList()) {
                if (!VOLATILE.contains(field.getKey())) {
                    child.addExtra(field);
                }
            }
            builder.addEmbedded(child);
        }
        return builder.build();
    }

    private static void assertSameFirstValue(String where, String v1, MetadataValue v2) {
        switch (v2.getValuesCase()) {
            case STRINGS -> assertEquals(v1, v2.getStrings().getValues(0), where);
            case INTEGERS -> assertEquals(Long.parseLong(v1), v2.getIntegers().getValues(0), where);
            case NUMBERS -> assertEquals(Double.parseDouble(v1), v2.getNumbers().getValues(0),
                    where);
            case BOOLEANS -> assertEquals(parseBoolean(v1), v2.getBooleans().getValues(0), where);
            case TIMESTAMPS -> assertEquals(timestamp(v1), v2.getTimestamps().getValues(0), where);
            default -> fail(where + " is empty in v2");
        }
    }

    private static void assertTypedHome(String where, String key, String v1, Document doc) {
        DocumentMetadata meta = doc.getMetadata();
        if (key.equals(HttpHeaders.CONTENT_TYPE.getName())) {
            assertEquals(v1, doc.getContentType(), where);
        } else if (key.equals(TikaCoreProperties.RESOURCE_NAME_KEY.getName())) {
            assertEquals(v1, doc.getOrigin().getFilename(), where);
        } else if (key.equals(HttpHeaders.CONTENT_LENGTH.getName())) {
            assertEquals(Long.parseLong(v1), doc.getOrigin().getByteSize(), where);
        } else if (key.equals(SHA256_KEY)) {
            assertEquals(v1, doc.getOrigin().getSha256(), where);
        } else if (key.equals(TikaCoreProperties.TIKA_PARSED_BY.getName())
                || key.equals(TikaCoreProperties.TIKA_PARSED_BY_FULL_SET.getName())) {
            assertTrue(doc.getStatus().getParsersUsedList().contains(v1), where);
        } else if (key.equals(TikaCoreProperties.TITLE.getName())) {
            assertEquals(v1, meta.getTitle(), where);
        } else if (key.equals(TikaCoreProperties.DESCRIPTION.getName())) {
            assertEquals(v1, meta.getDescription(), where);
        } else if (key.equals(TikaCoreProperties.RIGHTS.getName())) {
            assertEquals(v1, meta.getRights(), where);
        } else if (key.equals(TikaCoreProperties.CREATED.getName())) {
            assertEquals(timestamp(v1), meta.getCreated(), where);
        } else if (key.equals(TikaCoreProperties.MODIFIED.getName())) {
            assertEquals(timestamp(v1), meta.getModified(), where);
        } else if (key.equals(TikaCoreProperties.CREATOR.getName())) {
            assertEquals(v1, meta.getAuthors(0), where);
        } else if (key.equals(TikaCoreProperties.SUBJECT.getName())) {
            assertEquals(v1, meta.getKeywords(0), where);
        } else if (key.equals(TikaCoreProperties.LANGUAGE.getName())) {
            assertEquals(v1, meta.getLanguages(0), where);
        } else if (key.equals(TikaCoreProperties.PUBLISHER.getName())) {
            assertEquals(v1, meta.getPublishers(0), where);
        } else if (key.equals(TikaCoreProperties.IDENTIFIER.getName())) {
            assertEquals(v1, meta.getIdentifiers(0), where);
        } else {
            fail(where + ": v1 sent it, v2 lost it");
        }
        assertFalse(v1.isEmpty(), where);
    }

    private static Boolean parseBoolean(String v) {
        return switch (v.toLowerCase(Locale.ROOT)) {
            case "true", "yes", "1" -> Boolean.TRUE;
            case "false", "no", "0" -> Boolean.FALSE;
            default -> null;
        };
    }

    private static Timestamp timestamp(String v) {
        Instant instant = TikaDates.parse(v).orElseThrow().toInstant();
        return Timestamp.newBuilder().setSeconds(instant.getEpochSecond())
                .setNanos(instant.getNano()).build();
    }
}
