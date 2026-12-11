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

import java.util.concurrent.TimeUnit;

import io.grpc.Channel;
import io.grpc.ManagedChannel;

import org.apache.tika.grpc.v2.Document;
import org.apache.tika.grpc.v2.FetchAndParseRequest;
import org.apache.tika.grpc.v2.TikaV2ServiceGrpc;

/**
 * Parses one document through a fetcher the server already has and prints the typed
 * Document.
 * <pre>
 * FetchAndParseExample &lt;host:port&gt; &lt;fetcher-id&gt; &lt;fetch-key&gt;
 * </pre>
 * The fetcher comes from the server's config or was saved through the v1 service.
 */
public final class FetchAndParseExample {

    private FetchAndParseExample() {
    }

    public static void main(String[] args) throws Exception {
        if (args.length != 3) {
            System.err.println("usage: FetchAndParseExample <host:port> <fetcher-id> <fetch-key>");
            System.exit(2);
        }
        ManagedChannel channel = Channels.plaintext(args[0]);
        try {
            System.out.print(Documents.describe(fetchAndParse(channel, args[1], args[2])));
        } finally {
            Channels.close(channel);
        }
    }

    /**
     * One unary call. A deadline is set because a parse can take minutes; without one a stuck
     * call waits forever. The server stops waiting for a worker when the deadline passes.
     */
    public static Document fetchAndParse(Channel channel, String fetcherId, String fetchKey) {
        return TikaV2ServiceGrpc.newBlockingStub(channel)
                .withDeadlineAfter(2, TimeUnit.MINUTES)
                .fetchAndParse(FetchAndParseRequest.newBuilder()
                        .setFetcherId(fetcherId)
                        .setFetchKey(fetchKey)
                        .build())
                .getDocument();
    }
}
