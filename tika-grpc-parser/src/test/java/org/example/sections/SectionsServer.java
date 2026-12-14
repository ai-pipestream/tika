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
package org.example.sections;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;

import io.grpc.ManagedChannel;
import io.grpc.Server;
import io.grpc.Status;
import io.grpc.inprocess.InProcessChannelBuilder;
import io.grpc.inprocess.InProcessServerBuilder;
import io.grpc.stub.ServerCallStreamObserver;
import io.grpc.stub.StreamObserver;
import org.example.sections.v1.Section;
import org.example.sections.v1.SectionServiceGrpc;
import org.example.sections.v1.SplitRequest;
import org.example.sections.v1.SplitResponse;
import org.example.sections.v1.SplitStreamRequest;

/**
 * The toy section service, in process. A real one would run anywhere and be written in
 * anything. A document containing {@code FAIL} is rejected with INVALID_ARGUMENT.
 */
public final class SectionsServer extends SectionServiceGrpc.SectionServiceImplBase {

    public static final String NAME = "tika-grpc-parser-sections";

    private static Server server;
    private static ManagedChannel channel;

    /** Counted down each time a client cancels a call. */
    public static volatile CountDownLatch cancelled = new CountDownLatch(1);

    private SectionsServer() {
    }

    public static synchronized void start() throws IOException {
        if (server == null) {
            server = InProcessServerBuilder.forName(NAME).addService(new SectionsServer())
                    .build().start();
            channel = InProcessChannelBuilder.forName(NAME).build();
        }
    }

    public static synchronized void stop() {
        if (server != null) {
            channel.shutdownNow();
            server.shutdownNow();
            server = null;
            channel = null;
        }
    }

    static synchronized ManagedChannel channel() {
        return channel;
    }

    @Override
    public void split(SplitRequest request, StreamObserver<SplitResponse> reply) {
        String text = request.getText().toStringUtf8();
        if (text.contains("FAIL")) {
            reply.onError(Status.INVALID_ARGUMENT.withDescription("no FAIL allowed")
                    .asRuntimeException());
            return;
        }
        reply.onNext(SplitResponse.newBuilder().addAllSections(sections(text)).build());
        reply.onCompleted();
    }

    @Override
    public StreamObserver<SplitStreamRequest> splitStream(StreamObserver<Section> reply) {
        ServerCallStreamObserver<Section> call = (ServerCallStreamObserver<Section>) reply;
        call.setOnCancelHandler(() -> cancelled.countDown());
        StringBuilder pending = new StringBuilder();
        return new StreamObserver<>() {
            private boolean failed;

            @Override
            public void onNext(SplitStreamRequest request) {
                if (failed) {
                    return;
                }
                pending.append(request.getChunk().toString(StandardCharsets.UTF_8));
                if (pending.indexOf("FAIL") >= 0) {
                    failed = true;
                    reply.onError(Status.INVALID_ARGUMENT.withDescription("no FAIL allowed")
                            .asRuntimeException());
                    return;
                }
                // a section is complete once the next heading has begun
                int next = pending.lastIndexOf("\n# ");
                if (next > 0) {
                    for (Section section : sections(pending.substring(0, next + 1))) {
                        reply.onNext(section);
                    }
                    pending.delete(0, next + 1);
                }
            }

            @Override
            public void onError(Throwable t) {
            }

            @Override
            public void onCompleted() {
                if (failed) {
                    return;
                }
                for (Section section : sections(pending.toString())) {
                    reply.onNext(section);
                }
                reply.onCompleted();
            }
        };
    }

    static List<Section> sections(String text) {
        List<Section> sections = new ArrayList<>();
        String heading = null;
        StringBuilder body = new StringBuilder();
        for (String line : text.split("\n", -1)) {
            if (line.startsWith("# ")) {
                if (heading != null) {
                    sections.add(section(heading, body));
                }
                heading = line.substring(2).trim();
                body.setLength(0);
            } else if (heading != null) {
                body.append(line).append('\n');
            }
        }
        if (heading != null) {
            sections.add(section(heading, body));
        }
        return sections;
    }

    private static Section section(String heading, StringBuilder body) {
        String text = body.toString().trim();
        int words = text.isEmpty() ? 0 : text.split("\\s+").length;
        return Section.newBuilder().setHeading(heading).setBody(text).setWords(words).build();
    }
}
