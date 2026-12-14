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
package org.apache.tika.pipes.fetcher.httpstream;

import static java.nio.charset.StandardCharsets.US_ASCII;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import org.apache.tika.io.TikaInputStream;
import org.apache.tika.metadata.Metadata;
import org.apache.tika.metadata.TikaCoreProperties;
import org.apache.tika.parser.ParseContext;
import org.apache.tika.plugins.ExtensionConfig;

public class HttpStreamFetcherTest {

    private static final int HALF = 4 * 1024 * 1024;
    private static final byte[] LINE = "a line of the body\n".getBytes(US_ASCII);

    private static ServerSocket server;
    private static String base;
    private static volatile CountDownLatch secondHalf = new CountDownLatch(0);

    /** A bare HTTP/1.1 server: one request per connection, the body ends when it closes. */
    @BeforeAll
    static void start() throws IOException {
        server = new ServerSocket(0, 50, InetAddress.getLoopbackAddress());
        base = "http://127.0.0.1:" + server.getLocalPort();
        Thread accept = new Thread(() -> {
            while (!server.isClosed()) {
                try {
                    Socket socket = server.accept();
                    Thread serve = new Thread(() -> serve(socket));
                    serve.setDaemon(true);
                    serve.start();
                } catch (IOException e) {
                    return;
                }
            }
        });
        accept.setDaemon(true);
        accept.start();
    }

    private static void serve(Socket socket) {
        try (socket; OutputStream out = socket.getOutputStream()) {
            BufferedReader in = new BufferedReader(
                    new InputStreamReader(socket.getInputStream(), US_ASCII));
            String path = in.readLine().split(" ")[1];
            for (String line = in.readLine(); line != null && !line.isEmpty();
                    line = in.readLine()) {
                // headers ignored
            }
            switch (path) {
                case "/crawl.warc" -> {
                    // two halves, the second held back until the test lets it go
                    out.write("HTTP/1.1 200 OK\r\nConnection: close\r\n\r\n"
                            .getBytes(US_ASCII));
                    writeLines(out, HALF);
                    out.flush();
                    if (secondHalf.await(30, TimeUnit.SECONDS)) {
                        writeLines(out, HALF);
                    }
                }
                case "/moved" -> out.write(("HTTP/1.1 302 Found\r\nLocation: " + base
                        + "/crawl.warc\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
                        .getBytes(US_ASCII));
                default -> out.write(("HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\n"
                        + "Connection: close\r\n\r\n").getBytes(US_ASCII));
            }
        } catch (IOException e) {
            // the client went away
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    @AfterAll
    static void stop() throws IOException {
        server.close();
    }

    @Test
    void theBodyReachesTheParserAsItArrivesWithNoFile() throws Exception {
        secondHalf = new CountDownLatch(1);
        Metadata metadata = new Metadata();
        try (TikaInputStream tis = fetcher().fetch(base + "/crawl.warc", metadata,
                new ParseContext())) {
            assertFalse(tis.hasFile());
            // the first bytes are here while the server still holds back the second half
            byte[] buffer = new byte[64 * 1024];
            long read = tis.read(buffer);
            assertTrue(read > 0);
            secondHalf.countDown();
            for (int n; (n = tis.read(buffer)) > 0; ) {
                read += n;
            }
            assertEquals(2L * (HALF / LINE.length * LINE.length), read);
            assertFalse(tis.hasFile());
        }
        assertEquals(200, metadata.getInt(HttpStreamFetcher.HTTP_STATUS_CODE));
        assertEquals(0, metadata.getInt(HttpStreamFetcher.HTTP_NUM_REDIRECTS));
        assertEquals("crawl.warc", metadata.get(TikaCoreProperties.RESOURCE_NAME_KEY));
    }

    @Test
    void redirectsAreFollowedAndRecorded() throws Exception {
        secondHalf = new CountDownLatch(0);
        Metadata metadata = new Metadata();
        try (TikaInputStream tis = fetcher().fetch(base + "/moved", metadata,
                new ParseContext())) {
            assertTrue(tis.read() >= 0);
        }
        assertEquals(1, metadata.getInt(HttpStreamFetcher.HTTP_NUM_REDIRECTS));
        assertEquals(base + "/crawl.warc", metadata.get(HttpStreamFetcher.HTTP_TARGET_URL));
    }

    @Test
    void aBadStatusOrAnotherSchemeFailsTheFetch() throws Exception {
        HttpStreamFetcher fetcher = fetcher();
        IOException missing = assertThrows(IOException.class,
                () -> fetcher.fetch(base + "/missing", new Metadata(), new ParseContext()));
        assertTrue(missing.getMessage().contains("404"), missing.getMessage());
        IOException file = assertThrows(IOException.class,
                () -> fetcher.fetch("file:///etc/passwd", new Metadata(), new ParseContext()));
        assertTrue(file.getMessage().contains("only http and https"), file.getMessage());
    }

    private static HttpStreamFetcher fetcher() throws Exception {
        return new HttpStreamFetcher(new ExtensionConfig("web", "http-stream-fetcher",
                "{\"connectTimeoutMillis\": 5000, \"requestTimeoutMillis\": 10000}"));
    }

    private static void writeLines(OutputStream out, int bytes) throws IOException {
        for (int i = 0; i + LINE.length <= bytes; i += LINE.length) {
            out.write(LINE);
        }
    }
}
