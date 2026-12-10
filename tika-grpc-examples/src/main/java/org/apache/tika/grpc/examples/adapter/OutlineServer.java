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
package org.apache.tika.grpc.examples.adapter;

import java.nio.charset.StandardCharsets;
import java.util.concurrent.TimeUnit;

import io.grpc.Server;
import io.grpc.ServerBuilder;
import io.grpc.stub.StreamObserver;

import org.apache.tika.grpc.examples.outline.v1.OutlineRequest;
import org.apache.tika.grpc.examples.outline.v1.OutlineResponse;
import org.apache.tika.grpc.examples.outline.v1.OutlineServiceGrpc;
import org.apache.tika.grpc.examples.outline.v1.Section;

/**
 * The external parser of the adapter example: a gRPC service that splits plain text into
 * sections at lines starting with {@code "# "}. A real one would be written in whatever
 * language has the best parser for the format; tika-grpc only needs its protos.
 * <pre>
 * OutlineServer &lt;port&gt;
 * </pre>
 */
public final class OutlineServer extends OutlineServiceGrpc.OutlineServiceImplBase {

    public static void main(String[] args) throws Exception {
        if (args.length != 1) {
            System.err.println("usage: OutlineServer <port>");
            System.exit(2);
        }
        Server server = start(Integer.parseInt(args[0]));
        System.out.println("outline parser listening on port " + server.getPort());
        server.awaitTermination();
    }

    /** Starts the service on {@code port}, or on a free port when it is 0. */
    public static Server start(int port) throws Exception {
        return ServerBuilder.forPort(port).addService(new OutlineServer()).build().start();
    }

    public static void stop(Server server) throws InterruptedException {
        server.shutdownNow().awaitTermination(10, TimeUnit.SECONDS);
    }

    @Override
    public void outline(OutlineRequest request, StreamObserver<OutlineResponse> reply) {
        reply.onNext(outline(request.getText().toString(StandardCharsets.UTF_8),
                request.getMaxSections()));
        reply.onCompleted();
    }

    static OutlineResponse outline(String text, int maxSections) {
        OutlineResponse.Builder response = OutlineResponse.newBuilder();
        Section.Builder section = null;
        String[] lines = text.split("\n", -1);
        for (int i = 0; i < lines.length; i++) {
            String line = lines[i];
            if (line.startsWith("# ")) {
                if (section != null) {
                    response.addSections(section);
                }
                if (maxSections > 0 && response.getSectionsCount() == maxSections) {
                    return response.setStoppedEarly(true).build();
                }
                section = Section.newBuilder().setHeading(line.substring(2).trim())
                        .setLine(i + 1);
                continue;
            }
            long words = words(line);
            response.setWords(response.getWords() + words);
            if (section != null) {
                section.setWords(section.getWords() + words);
            }
        }
        if (section != null) {
            response.addSections(section);
        }
        return response.build();
    }

    private static long words(String line) {
        String trimmed = line.trim();
        return trimmed.isEmpty() ? 0 : trimmed.split("\\s+").length;
    }
}
