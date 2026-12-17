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
package org.apache.tika.pipes.grpc;

import java.io.IOException;
import java.io.InputStream;
import java.io.InterruptedIOException;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;

import com.google.protobuf.ByteString;
import io.grpc.Status;

/**
 * A ParseBytesStream upload on its way to the forked worker. The call adds each chunk as it
 * arrives; the pipes client reads this stream only when the worker asks for its next piece.
 * The call asks gRPC for another message each time one is taken, so at most {@link #CAPACITY}
 * wait here: a client that sends faster than the worker parses is held back by gRPC flow
 * control, and the server holds a few chunks, never the upload, in memory or on disk.
 * <p>
 * Size, SHA-256 and the first {@link #PREFIX_BYTES} bytes (to detect the type when the parse
 * records none) are taken as the chunks arrive, so they cover the whole upload even when the
 * parser stops reading early.
 */
final class UploadPipe extends InputStream {

    /** Chunks asked for or waiting at once. */
    static final int CAPACITY = 4;

    static final int PREFIX_BYTES = 64 * 1024;

    // compared by identity
    private static final ByteString END = ByteString.copyFromUtf8("end");

    private final BlockingQueue<ByteString> queue = new LinkedBlockingQueue<>();
    private final Runnable requestOne;
    private final long stallMillis;
    private final MessageDigest sha256;
    private volatile ByteString prefix = ByteString.EMPTY;
    private volatile long size;
    private volatile Status failure;
    private String digest;

    // the reader's
    private InputStream current = InputStream.nullInputStream();
    private boolean ended;

    /**
     * @param requestOne  asks gRPC for one more message
     * @param stallMillis how long a read waits for the client's next chunk
     */
    UploadPipe(Runnable requestOne, long stallMillis) {
        this.requestOne = requestOne;
        this.stallMillis = stallMillis;
        try {
            this.sha256 = MessageDigest.getInstance("SHA-256");
        } catch (NoSuchAlgorithmException e) {
            // Every JVM must provide SHA-256.
            throw new IllegalStateException(e);
        }
    }

    /** Adds a chunk the client sent. Call it from the call's thread. */
    void add(ByteString chunk) {
        if (chunk.isEmpty()) {
            requestOne.run();
            return;
        }
        chunk.asReadOnlyByteBufferList().forEach(sha256::update);
        int room = PREFIX_BYTES - prefix.size();
        if (room > 0) {
            prefix = prefix.concat(chunk.substring(0, Math.min(room, chunk.size())));
        }
        size += chunk.size();
        queue.add(chunk);
    }

    /** The client closed its side: everything it sent has been added. */
    void complete() {
        queue.add(END);
    }

    /** Stops the upload; the next read throws with the status's description. */
    void fail(Status status) {
        if (failure == null) {
            failure = status;
        }
        queue.add(END);
    }

    /** Why the upload stopped, or {@code null}. */
    Status failure() {
        return failure;
    }

    /** Bytes received so far. */
    long size() {
        return size;
    }

    /** Lowercase hex SHA-256 of the upload; ask once it has ended. */
    String sha256() {
        if (digest == null) {
            digest = HexFormat.of().formatHex(sha256.digest());
        }
        return digest;
    }

    /** The upload's first bytes. */
    ByteString prefix() {
        return prefix;
    }

    @Override
    public int read() throws IOException {
        byte[] one = new byte[1];
        return read(one, 0, 1) < 0 ? -1 : one[0] & 0xFF;
    }

    @Override
    public int read(byte[] b, int off, int len) throws IOException {
        if (len == 0) {
            return 0;
        }
        while (true) {
            if (failure != null) {
                throw new IOException(failure.getDescription());
            }
            int n = current.read(b, off, len);
            if (n > 0) {
                return n;
            }
            if (ended) {
                return -1;
            }
            advance();
        }
    }

    /**
     * Waits for the upload's first chunk, as long as a read waits for the next one. Call it
     * once, before the first read.
     *
     * @return {@code false} when the upload ended or failed before any content arrived;
     *         {@link #failure()} is {@code null} for one that ended
     */
    boolean awaitContent() throws InterruptedIOException {
        advance();
        return failure == null && !ended;
    }

    /** Takes the call's next chunk, or notes that the upload ended or the client stalled. */
    private void advance() throws InterruptedIOException {
        ByteString next;
        try {
            next = queue.poll(stallMillis, TimeUnit.MILLISECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new InterruptedIOException("interrupted waiting for the upload");
        }
        if (next == null) {
            fail(Status.RESOURCE_EXHAUSTED.withDescription("the client sent nothing for "
                    + stallMillis + " ms; " + size + " bytes had arrived"));
        } else if (next == END) {
            ended = true;
        } else {
            requestOne.run();
            current = next.newInput();
        }
    }

    /**
     * Reads what is left of the upload and drops it, so the size and digest cover it all.
     *
     * @return {@code false} when the upload failed; {@link #failure()} says why
     */
    boolean drain() {
        byte[] skip = new byte[64 * 1024];
        try {
            while (read(skip, 0, skip.length) >= 0) {
                // dropped
            }
            return true;
        } catch (IOException e) {
            return false;
        }
    }
}
