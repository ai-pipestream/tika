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
package org.apache.tika.pipes.core;

import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import org.apache.tika.metadata.Metadata;
import org.apache.tika.parser.ParseContext;
import org.apache.tika.pipes.api.FetchEmitTuple;
import org.apache.tika.pipes.api.emitter.EmitKey;
import org.apache.tika.pipes.api.fetcher.FetchKey;
import org.apache.tika.pipes.core.fetcher.BytesFetcher;
import org.apache.tika.pipes.core.fetcher.StreamedBytes;
import org.apache.tika.pipes.core.protocol.PipesMessage;

/**
 * A scripted worker asks for far more of a streamed request's bytes than the connection
 * holds, then stops reading, as a worker busy writing its own frames does. The client's
 * content reply is then stuck in its write. An interrupt of the caller must still end
 * process() and close the connection.
 */
public class PipesClientStuckContentReplyTest {

    private static final int PIECE = 256 * 1024;
    // 32 MiB asked for: far more than the socket buffers on both ends hold
    private static final int PIECES = 128;

    @Test
    // a separate thread: a client that waits on the stuck write cannot be interrupted, and the
    // test should fail rather than hang the build
    @Timeout(value = 60, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void anInterruptEndsARequestWhoseContentReplyIsStuck() throws Exception {
        try (ServerSocket serverSocket = new ServerSocket()) {
            // a small receive buffer on the worker's end, so the client's write fills it soon
            serverSocket.setReceiveBufferSize(8 * 1024);
            serverSocket.bind(new InetSocketAddress("localhost", 0));
            CountDownLatch asked = new CountDownLatch(1);
            CountDownLatch connectionClosed = new CountDownLatch(1);
            Thread worker = new Thread(() -> runWorkerThatStopsReading(serverSocket, asked,
                    connectionClosed));
            worker.setDaemon(true);
            worker.start();

            AtomicLong served = new AtomicLong();
            InputStream endless = new InputStream() {
                @Override
                public int read() {
                    served.incrementAndGet();
                    return 0;
                }

                @Override
                public int read(byte[] b, int off, int len) {
                    served.addAndGet(len);
                    return len;
                }
            };
            ParseContext parseContext = new ParseContext();
            parseContext.set(StreamedBytes.class, new StreamedBytes(endless));
            FetchEmitTuple tuple = new FetchEmitTuple("stuck", new FetchKey(BytesFetcher.FETCHER_ID,
                    "stuck"), new EmitKey(), new Metadata(), parseContext,
                    FetchEmitTuple.ON_PARSE_EXCEPTION.SKIP);

            SentinelServerManager manager = new SentinelServerManager(serverSocket.getLocalPort());
            try (PipesClient client = new PipesClient(new PipesConfig(), manager)) {
                AtomicReference<Throwable> fromProcess = new AtomicReference<>();
                CountDownLatch processReturned = new CountDownLatch(1);
                Thread caller = new Thread(() -> {
                    try {
                        client.process(tuple);
                    } catch (Throwable t) {
                        fromProcess.set(t);
                    } finally {
                        processReturned.countDown();
                    }
                });
                caller.setDaemon(true);
                caller.start();

                assertTrue(asked.await(15, TimeUnit.SECONDS),
                        "the scripted worker never got the request; the test proves nothing");
                awaitStuck(served);
                caller.interrupt();

                assertTrue(processReturned.await(15, TimeUnit.SECONDS),
                        "process() did not return after the interrupt: it waits on the stuck"
                                + " content reply");
                assertTrue(fromProcess.get() instanceof InterruptedException,
                        "process() must rethrow the interrupt, got: " + fromProcess.get());
                assertTrue(connectionClosed.await(5, TimeUnit.SECONDS),
                        "the interrupted client left its connection open");
                assertTrue(manager.abandoned, "the manager was not told");
            }
        }
    }

    /** Waits until the client stops taking bytes from the source: its write is stuck. */
    private static void awaitStuck(AtomicLong served) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
        long last = -1;
        while (true) {
            assertTrue(System.nanoTime() < deadline,
                    "the client kept writing; the connection never filled");
            Thread.sleep(300);
            long now = served.get();
            if (now > 0 && now == last) {
                assertTrue(now < (long) PIECES * PIECE,
                        "every piece went out; the test proves nothing");
                return;
            }
            last = now;
        }
    }

    /**
     * READY, take the NEW_REQUEST, ask for {@link #PIECES} pieces, then send heartbeats and
     * never read again. The heartbeats wake the client's read loop, so it sees the interrupt.
     */
    private static void runWorkerThatStopsReading(ServerSocket serverSocket,
            CountDownLatch asked, CountDownLatch connectionClosed) {
        try (Socket socket = serverSocket.accept();
                DataInputStream in = new DataInputStream(socket.getInputStream());
                DataOutputStream out = new DataOutputStream(socket.getOutputStream())) {
            PipesMessage.ready().write(out);
            PipesMessage.read(in); // NEW_REQUEST
            for (int i = 0; i < PIECES; i++) {
                PipesMessage.contentRequest(PIECE).write(out);
            }
            asked.countDown();
            while (true) {
                PipesMessage.working().write(out);
                Thread.sleep(50);
            }
        } catch (IOException e) {
            // the client closed the connection
            connectionClosed.countDown();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
