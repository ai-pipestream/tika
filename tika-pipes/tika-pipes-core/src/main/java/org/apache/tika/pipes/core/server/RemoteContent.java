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
package org.apache.tika.pipes.core.server;

import java.io.IOException;
import java.io.InputStream;
import java.io.InterruptedIOException;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;

import org.apache.tika.config.ParseTimeout;
import org.apache.tika.pipes.core.protocol.PipesMessage;
import org.apache.tika.pipes.core.protocol.PipesMessageType;

/**
 * A request's bytes in the worker when the parent streams them. The parse reads this
 * stream; the connection's loop thread asks the parent for the next pieces and hands the
 * replies in, so only that thread ever touches the socket. At most a window of pieces
 * ({@code pipes.streamedBytesWindowBytes}, 8 MiB by default) is asked for or waiting at
 * once: that is all of the document the worker holds here, however big it is, and nothing
 * goes to disk.
 */
final class RemoteContent extends InputStream {

    static final int CHUNK_BYTES = 256 * 1024;

    private static final Object END = new Object();

    private final BlockingQueue<Object> arrived = new LinkedBlockingQueue<>();
    private final ParseTimeout parseTimeout;
    private final int chunkBytes;
    private final int window;

    // the loop thread's
    private int asked;
    private boolean ended;

    // the parse thread's
    private byte[] current = new byte[0];
    private int pos;
    private boolean finished;
    private IOException failure;
    private volatile boolean closed;

    /**
     * @param parseTimeout the task's timeout; each piece that arrives counts as progress
     * @param chunkBytes   the most to ask for at a time
     * @param window       the most pieces asked for or waiting at once
     */
    RemoteContent(ParseTimeout parseTimeout, int chunkBytes, int window) {
        this.parseTimeout = parseTimeout;
        this.chunkBytes = chunkBytes;
        this.window = window;
    }

    int chunkBytes() {
        return chunkBytes;
    }

    /** How many more pieces to ask for now. */
    int room() {
        if (ended || closed) {
            return 0;
        }
        return Math.max(0, window - asked - arrived.size());
    }

    /** Whether replies are still worth reading as they come. */
    boolean pumping() {
        return !ended && !closed;
    }

    /** Counts one CONTENT_REQUEST written. */
    void asked() {
        asked++;
    }

    /** Whether a CONTENT_REQUEST has not been answered yet. */
    boolean waiting() {
        return asked > 0;
    }

    /** Takes in the parent's answer to the oldest CONTENT_REQUEST. */
    void accept(PipesMessage reply) {
        if (asked > 0) {
            asked--;
        }
        if (ended) {
            return;
        }
        if (reply.type() == PipesMessageType.CONTENT_CHUNK) {
            arrived.add(reply.payload());
            if (parseTimeout != null) {
                parseTimeout.checkpoint();
            }
        } else if (reply.type() == PipesMessageType.CONTENT_END) {
            ended = true;
            arrived.add(END);
        } else {
            fail("the document's bytes stopped coming: "
                    + new String(reply.payload(), StandardCharsets.UTF_8));
        }
    }

    /** Ends the stream with an error, unless it has ended; the parse sees it on its next read. */
    void fail(String reason) {
        if (!ended) {
            ended = true;
            arrived.add(new IOException(reason));
        }
    }

    @Override
    public int read() throws IOException {
        if (!fill()) {
            return -1;
        }
        return current[pos++] & 0xFF;
    }

    @Override
    public int read(byte[] b, int off, int len) throws IOException {
        if (len == 0) {
            return 0;
        }
        if (!fill()) {
            return -1;
        }
        int n = Math.min(len, current.length - pos);
        System.arraycopy(current, pos, b, off, n);
        pos += n;
        return n;
    }

    @Override
    public int available() {
        return current.length - pos;
    }

    @Override
    public void close() {
        closed = true;
        arrived.clear();
        current = new byte[0];
        pos = 0;
    }

    private boolean fill() throws IOException {
        while (pos == current.length) {
            if (failure != null) {
                throw new IOException(failure.getMessage(), failure);
            }
            if (finished || closed) {
                return false;
            }
            Object next;
            try {
                next = arrived.take();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new InterruptedIOException("interrupted waiting for the document's bytes");
            }
            if (next == END) {
                finished = true;
                return false;
            }
            if (next instanceof IOException e) {
                failure = e;
                throw e;
            }
            current = (byte[]) next;
            pos = 0;
        }
        return true;
    }
}
