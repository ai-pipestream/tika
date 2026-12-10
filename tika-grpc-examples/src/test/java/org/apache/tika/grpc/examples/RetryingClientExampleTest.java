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
package org.apache.tika.grpc.examples;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Duration;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.List;
import java.util.concurrent.TimeUnit;

import io.grpc.ManagedChannel;
import io.grpc.Server;
import io.grpc.Status;
import io.grpc.inprocess.InProcessChannelBuilder;
import io.grpc.inprocess.InProcessServerBuilder;
import io.grpc.stub.StreamObserver;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import org.apache.tika.grpc.v2.Document;
import org.apache.tika.grpc.v2.FetchAndParseRequest;
import org.apache.tika.grpc.v2.FetchAndParseResponse;
import org.apache.tika.grpc.v2.ParseStatus;
import org.apache.tika.grpc.v2.TikaV2ServiceGrpc;

/**
 * The retry loop against a scripted service, for the answers a real server gives only under
 * load or failure: busy, down, then a Document.
 */
class RetryingClientExampleTest {

    private Server server;
    private ManagedChannel channel;

    @AfterEach
    void stop() throws Exception {
        if (channel != null) {
            channel.shutdownNow().awaitTermination(5, TimeUnit.SECONDS);
            server.shutdownNow().awaitTermination(5, TimeUnit.SECONDS);
        }
    }

    /** Answers each call with the next scripted status, or a Document when it is OK. */
    private void serve(Status... answers) throws Exception {
        Deque<Status> script = new ArrayDeque<>(List.of(answers));
        String name = InProcessServerBuilder.generateName();
        server = InProcessServerBuilder.forName(name).directExecutor()
                .addService(new TikaV2ServiceGrpc.TikaV2ServiceImplBase() {
                    @Override
                    public void fetchAndParse(FetchAndParseRequest request,
                                              StreamObserver<FetchAndParseResponse> response) {
                        Status next = script.isEmpty() ? Status.OK : script.poll();
                        if (!next.isOk()) {
                            response.onError(next.withDescription("scripted").asRuntimeException());
                            return;
                        }
                        response.onNext(FetchAndParseResponse.newBuilder()
                                .setFetchKey(request.getFetchKey())
                                .setDocument(Document.newBuilder()
                                        .setId(request.getFetchKey())
                                        .setStatus(ParseStatus.newBuilder()
                                                .setStatus(ParseStatus.Status.STATUS_SUCCESS)))
                                .build());
                        response.onCompleted();
                    }
                }).build().start();
        channel = InProcessChannelBuilder.forName(name).directExecutor().build();
    }

    @Test
    void retriesABusyOrDownServerWithGrowingBackoff() throws Exception {
        serve(Status.RESOURCE_EXHAUSTED, Status.UNAVAILABLE, Status.RESOURCE_EXHAUSTED);
        List<Duration> sleeps = new ArrayList<>();

        RetryingClientExample.Outcome outcome = RetryingClientExample.fetchAndParse(channel,
                "fs", "a.pdf", 5, Duration.ofMillis(100), sleeps::add);

        assertTrue(outcome.accepted());
        assertEquals(4, outcome.attempts());
        assertEquals(List.of(Duration.ofMillis(100), Duration.ofMillis(200),
                Duration.ofMillis(400)), sleeps);
    }

    @Test
    void givesUpAfterMaxAttempts() throws Exception {
        serve(Status.UNAVAILABLE, Status.UNAVAILABLE, Status.UNAVAILABLE);
        List<Duration> sleeps = new ArrayList<>();

        RetryingClientExample.Outcome outcome = RetryingClientExample.fetchAndParse(channel,
                "fs", "a.pdf", 3, Duration.ofMillis(10), sleeps::add);

        assertNull(outcome.document());
        assertEquals(Status.Code.UNAVAILABLE, outcome.status().getCode());
        assertEquals(3, outcome.attempts());
        assertEquals(2, sleeps.size(), "no sleep after the last attempt");
    }

    @ParameterizedTest
    @EnumSource(value = Status.Code.class, names = {"NOT_FOUND", "INVALID_ARGUMENT",
            "PERMISSION_DENIED", "INTERNAL", "UNIMPLEMENTED"})
    void neverRetriesAnAnswerARetryCannotChange(Status.Code code) throws Exception {
        serve(code.toStatus());
        List<Duration> sleeps = new ArrayList<>();

        RetryingClientExample.Outcome outcome = RetryingClientExample.fetchAndParse(channel,
                "fs", "a.pdf", 5, Duration.ofMillis(10), sleeps::add);

        assertEquals(code, outcome.status().getCode());
        assertEquals(1, outcome.attempts());
        assertEquals(List.of(), sleeps);
    }

    @Test
    void policyAcceptsPartialAndGivesUpOnFailedDocuments() {
        assertEquals(RetryPolicy.Decision.ACCEPT, RetryPolicy.decide(document(
                ParseStatus.Status.STATUS_PARTIAL)));
        assertEquals(RetryPolicy.Decision.GIVE_UP, RetryPolicy.decide(document(
                ParseStatus.Status.STATUS_FAILED)));
        assertEquals(RetryPolicy.Decision.GIVE_UP, RetryPolicy.decide(document(
                ParseStatus.Status.STATUS_UNSPECIFIED)));
        assertEquals(RetryPolicy.Decision.RETRY, RetryPolicy.decide(Status.DEADLINE_EXCEEDED));
    }

    private static Document document(ParseStatus.Status status) {
        return Document.newBuilder().setStatus(ParseStatus.newBuilder().setStatus(status)).build();
    }
}
