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

import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.concurrent.TimeUnit;

import com.google.protobuf.ByteString;
import io.grpc.Channel;
import io.grpc.ManagedChannel;

import org.apache.tika.grpc.v2.Document;
import org.apache.tika.grpc.v2.ParseBytesRequest;
import org.apache.tika.grpc.v2.TikaV2ServiceGrpc;

/**
 * Parses bytes the client already holds, such as a page a crawler downloaded, with no
 * fetcher on the server, and prints the typed Document.
 * <pre>
 * ParseBytesExample &lt;host:port&gt; &lt;file&gt; [source-uri]
 * </pre>
 * The server refuses content over its {@code parseBytesMaxContentBytes} (256 MiB unless set)
 * with {@code RESOURCE_EXHAUSTED}; for larger files, give the server a fetcher and use
 * {@link FetchAndParseExample}.
 */
public final class ParseBytesExample {

    private ParseBytesExample() {
    }

    public static void main(String[] args) throws Exception {
        if (args.length < 2 || args.length > 3) {
            System.err.println("usage: ParseBytesExample <host:port> <file> [source-uri]");
            System.exit(2);
        }
        Path file = Paths.get(args[1]);
        String name = file.getFileName().toString();
        ParseBytesRequest.Builder request = ParseBytesRequest.newBuilder()
                .setCorrelationId(name)
                .setContent(ByteString.copyFrom(Files.readAllBytes(file)))
                .setResourceName(name);
        if (args.length == 3) {
            request.setSourceUri(args[2]);
        }
        ManagedChannel channel = Channels.plaintext(args[0]);
        try {
            System.out.print(Documents.describe(parseBytes(channel, request.build())));
        } finally {
            Channels.close(channel);
        }
    }

    /** One unary call, with a deadline for the same reason as a fetch. */
    public static Document parseBytes(Channel channel, ParseBytesRequest request) {
        return TikaV2ServiceGrpc.newBlockingStub(channel)
                .withDeadlineAfter(2, TimeUnit.MINUTES)
                .parseBytes(request)
                .getDocument();
    }

    /**
     * What a crawler sends for one fetched page: the URL as the correlation id, both URLs
     * recorded in the Document's origin, the body cut at the crawler's size limit, and
     * {@code truncated} set when it was cut. A cut body that still parses comes back
     * {@code STATUS_PARTIAL}, since what was stored past the cut is gone without a trace.
     *
     * @param requestedUrl the URL the crawler asked for
     * @param finalUrl     the URL after redirects, which also names the file
     * @param body         the bytes the crawler read, possibly more than {@code sizeLimit}
     * @param sizeLimit    the most bytes the crawler keeps from one page
     */
    public static ParseBytesRequest crawledPage(String requestedUrl, String finalUrl,
                                                byte[] body, int sizeLimit) {
        boolean cut = body.length > sizeLimit;
        return ParseBytesRequest.newBuilder()
                .setCorrelationId(requestedUrl)
                .setContent(ByteString.copyFrom(body, 0, cut ? sizeLimit : body.length))
                .setResourceName(fileName(finalUrl))
                .setSourceUri(requestedUrl)
                .setEffectiveUri(finalUrl)
                .setTruncated(cut)
                .build();
    }

    /** The last path segment, which helps detection when the bytes alone are ambiguous. */
    static String fileName(String url) {
        String path = URI.create(url).getPath();
        if (path == null) {
            return "";
        }
        int slash = path.lastIndexOf('/');
        return slash < 0 ? path : path.substring(slash + 1);
    }
}
