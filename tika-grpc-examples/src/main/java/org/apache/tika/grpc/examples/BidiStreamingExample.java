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

import java.io.PrintStream;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import io.grpc.Channel;
import io.grpc.ManagedChannel;
import io.grpc.stub.StreamObserver;

import org.apache.tika.grpc.v2.Document;
import org.apache.tika.grpc.v2.FetchAndParseBiDirectionalStreamingRequest;
import org.apache.tika.grpc.v2.FetchAndParseBiDirectionalStreamingResponse;
import org.apache.tika.grpc.v2.TikaV2ServiceGrpc;

/**
 * Parses many documents over one bidirectional stream: requests go out as fast as the
 * client likes, and each Document comes back in request order, matched by its fetch key.
 * <pre>
 * BidiStreamingExample &lt;host:port&gt; &lt;fetcher-id&gt; &lt;fetch-key&gt;...
 * </pre>
 * A document that fails to parse is a {@code STATUS_FAILED} Document on the stream, not an
 * error, so one bad file does not end the stream. A server failure (no worker free, an
 * unknown fetcher) closes the stream with a gRPC status, and the requests after it are
 * not answered.
 */
public final class BidiStreamingExample {

    private BidiStreamingExample() {
    }

    public static void main(String[] args) throws Exception {
        if (args.length < 3) {
            System.err.println("usage: BidiStreamingExample <host:port> <fetcher-id> "
                    + "<fetch-key>...");
            System.exit(2);
        }
        ManagedChannel channel = Channels.plaintext(args[0]);
        try {
            parseAll(channel, args[1], Arrays.asList(args).subList(2, args.length), System.out);
        } finally {
            Channels.close(channel);
        }
    }

    /** Sends every key on one stream and returns the Documents by fetch key, in order. */
    public static Map<String, Document> parseAll(Channel channel, String fetcherId,
                                                 List<String> fetchKeys, PrintStream out)
            throws Exception {
        Map<String, Document> documents = new LinkedHashMap<>();
        CompletableFuture<Void> done = new CompletableFuture<>();
        StreamObserver<FetchAndParseBiDirectionalStreamingRequest> requests =
                TikaV2ServiceGrpc.newStub(channel).fetchAndParseBiDirectionalStreaming(
                        new StreamObserver<>() {
                            @Override
                            public void onNext(FetchAndParseBiDirectionalStreamingResponse r) {
                                Document document = r.getDocument();
                                synchronized (documents) {
                                    documents.put(r.getFetchKey(), document);
                                }
                                out.println(r.getFetchKey() + ": "
                                        + document.getStatus().getStatus() + " "
                                        + document.getContentType());
                            }

                            @Override
                            public void onError(Throwable t) {
                                done.completeExceptionally(t);
                            }

                            @Override
                            public void onCompleted() {
                                done.complete(null);
                            }
                        });
        for (String fetchKey : fetchKeys) {
            requests.onNext(FetchAndParseBiDirectionalStreamingRequest.newBuilder()
                    .setFetcherId(fetcherId)
                    .setFetchKey(fetchKey)
                    .build());
        }
        requests.onCompleted();
        done.get(10, TimeUnit.MINUTES);
        synchronized (documents) {
            return new LinkedHashMap<>(documents);
        }
    }
}
