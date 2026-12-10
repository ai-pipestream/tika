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

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.Locale;

import io.grpc.ManagedChannel;

import org.apache.tika.pipes.grpc.TikaGrpcServer;

/**
 * A real tika-grpc server on a free port, with one forked worker and a file-system fetcher
 * named {@value #FETCHER_ID} over a directory of sample documents: what the examples talk to.
 */
final class ExampleServer implements AutoCloseable {

    static final String FETCHER_ID = "docs";
    /** Small, so the examples can show the limit without sending 256 MiB. */
    static final int PARSE_BYTES_LIMIT = 64 * 1024;

    final Path docs;
    final ManagedChannel channel;
    private final TikaGrpcServer server;

    private ExampleServer(Path docs, TikaGrpcServer server, ManagedChannel channel) {
        this.docs = docs;
        this.server = server;
        this.channel = channel;
    }

    static ExampleServer start(Path workDir) throws Exception {
        return start(workDir, null);
    }

    /**
     * @param externalParsers the {@code grpc.externalParsers} array as JSON, or {@code null}
     */
    static ExampleServer start(Path workDir, String externalParsers) throws Exception {
        Path docs = Files.createDirectories(workDir.resolve("docs"));
        writeSamples(docs);
        Path config = workDir.resolve("tika-config.json");
        Files.writeString(config, String.format(Locale.ROOT, """
                {
                  "metadata-list": { "typedValues": true },
                  "grpc": { "parseBytesMaxContentBytes": %d%s },
                  "pipes": {
                    "javaPath": %s,
                    "numClients": 1,
                    "forkedJvmArgs": ["-Xmx512m"],
                    "emitStrategy": { "type": "PASSBACK_ALL" }
                  },
                  "fetchers": {
                    "%s": { "file-system-fetcher": { "basePath": %s } }
                  },
                  "plugin-roots": %s
                }
                """,
                PARSE_BYTES_LIMIT,
                externalParsers == null ? "" : ", \"externalParsers\": " + externalParsers,
                json(Paths.get(System.getProperty("java.home"), "bin", "java").toString()),
                FETCHER_ID,
                json(docs.toAbsolutePath().toString()),
                json(Paths.get("target", "plugins").toAbsolutePath().toString())),
                StandardCharsets.UTF_8);
        TikaGrpcServer server = new TikaGrpcServer().setTikaConfig(config.toFile()).setPort(0);
        server.start();
        return new ExampleServer(docs, server,
                Channels.plaintext("localhost:" + server.getPort()));
    }

    private static String json(String s) {
        return "\"" + s.replace("\\", "\\\\").replace("\"", "\\\"") + "\"";
    }

    private static void writeSamples(Path docs) throws Exception {
        Files.writeString(docs.resolve("report.html"), """
                <html><head><title>Quarterly Report</title>
                <meta name="author" content="Jane Doe"/>
                <meta name="keywords" content="finance, q3"/></head>
                <body><p>Revenue went up.</p></body></html>
                """, StandardCharsets.UTF_8);
        Files.writeString(docs.resolve("memo.rtf"),
                "{\\rtf1\\ansi{\\info{\\title Memo}{\\author John Smith}"
                        + "{\\creatim\\yr2024\\mo3\\dy14\\hr9\\min30}}Meet at noon.}",
                StandardCharsets.US_ASCII);
        Files.writeString(docs.resolve("notes.txt"), "plain notes\n", StandardCharsets.UTF_8);
    }

    @Override
    public void close() throws Exception {
        Channels.close(channel);
        server.stop();
    }
}
