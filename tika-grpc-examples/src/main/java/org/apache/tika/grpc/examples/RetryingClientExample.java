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

import java.time.Duration;
import java.util.concurrent.TimeUnit;

import io.grpc.Channel;
import io.grpc.ManagedChannel;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;

import org.apache.tika.grpc.v2.Document;
import org.apache.tika.grpc.v2.FetchAndParseRequest;
import org.apache.tika.grpc.v2.TikaV2ServiceGrpc;

/**
 * A unary client that applies {@link RetryPolicy}: it retries when the server was busy or
 * down, with exponential backoff and never sooner than a busy server asked, and never retries
 * a document that failed to parse.
 * <pre>
 * RetryingClientExample &lt;host:port&gt; &lt;fetcher-id&gt; &lt;fetch-key&gt;
 * </pre>
 */
public final class RetryingClientExample {

    /** What the client ended with, and after how many calls. */
    public record Outcome(Document document, Status status, int attempts) {
        public boolean accepted() {
            return document != null && RetryPolicy.decide(document) == RetryPolicy.Decision.ACCEPT;
        }
    }

    /** Waits between attempts; a test passes one that does not sleep. */
    @FunctionalInterface
    public interface Sleeper {
        void sleep(Duration duration) throws InterruptedException;
    }

    private RetryingClientExample() {
    }

    public static void main(String[] args) throws Exception {
        if (args.length != 3) {
            System.err.println("usage: RetryingClientExample <host:port> <fetcher-id> <fetch-key>");
            System.exit(2);
        }
        ManagedChannel channel = Channels.plaintext(args[0]);
        try {
            Outcome outcome = fetchAndParse(channel, args[1], args[2], 5, Duration.ofMillis(200),
                    d -> Thread.sleep(d.toMillis()));
            if (outcome.document() != null) {
                System.out.print(Documents.describe(outcome.document()));
            } else {
                System.out.println("gave up after " + outcome.attempts() + " attempts: "
                        + outcome.status());
            }
        } finally {
            Channels.close(channel);
        }
    }

    public static Outcome fetchAndParse(Channel channel, String fetcherId, String fetchKey,
                                        int maxAttempts, Duration initialBackoff,
                                        Sleeper sleeper) throws InterruptedException {
        FetchAndParseRequest request = FetchAndParseRequest.newBuilder()
                .setFetcherId(fetcherId)
                .setFetchKey(fetchKey)
                .build();
        Duration backoff = initialBackoff;
        Status last = null;
        for (int attempt = 1; attempt <= maxAttempts; attempt++) {
            try {
                Document document = TikaV2ServiceGrpc.newBlockingStub(channel)
                        .withDeadlineAfter(2, TimeUnit.MINUTES)
                        .fetchAndParse(request)
                        .getDocument();
                // a Document is final: accepted, or failed in a way a retry will not change
                return new Outcome(document, Status.OK, attempt);
            } catch (StatusRuntimeException e) {
                last = e.getStatus();
                if (RetryPolicy.decide(e) != RetryPolicy.Decision.RETRY
                        || attempt == maxAttempts) {
                    return new Outcome(null, last, attempt);
                }
                Duration asked = RetryPolicy.retryDelay(e).orElse(Duration.ZERO);
                sleeper.sleep(asked.compareTo(backoff) > 0 ? asked : backoff);
                backoff = backoff.multipliedBy(2);
            }
        }
        return new Outcome(null, last, maxAttempts);
    }
}
