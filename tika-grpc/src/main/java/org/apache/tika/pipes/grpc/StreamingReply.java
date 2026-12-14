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

import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;

import io.grpc.Status;
import io.grpc.stub.ServerCallStreamObserver;
import io.grpc.stub.StreamObserver;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.tika.grpc.mapper.DocumentBuilder;
import org.apache.tika.grpc.v2.EmbeddedDocument;
import org.apache.tika.metadata.Metadata;
import org.apache.tika.pipes.core.EmbeddedResultListener;

/**
 * The reply side of a v2 call that streams a parse: each embedded document goes to the
 * client as the forked worker finishes it, then the Document. The pipes client calls
 * {@link #onEmbedded} on the thread running the parse, the same thread that later sends
 * the Document or the error, so the observer is only ever used by one thread at a time.
 * <p>
 * Sends at the pace the client reads. Before each embedded document it waits until gRPC
 * has room to send; while it waits the pipes client reads nothing from the worker, and
 * the worker's queue and socket fill up and stop the parse. Nothing piles up in memory.
 * A client that leaves no room for {@code stallMillis} gets {@code RESOURCE_EXHAUSTED},
 * and the parse finishes without sending anything more.
 * <p>
 * The room is checked with {@link ServerCallStreamObserver#isReady()}, polled rather than
 * signalled: FetchAndParseStream parses inside a call callback, so gRPC cannot run the
 * on-ready handler until it returns. ParseBytesStream parses on a thread of its own,
 * since its callbacks must keep taking the upload in; polling serves both.
 */
final class StreamingReply<R> implements StreamObserver<R>, EmbeddedResultListener {

    private static final Logger LOG = LoggerFactory.getLogger(StreamingReply.class);

    private static final long MAX_PAUSE_NANOS = TimeUnit.MILLISECONDS.toNanos(20);

    private final StreamObserver<R> observer;
    private final ServerCallStreamObserver<R> call;
    private final TikaGrpcV2ServerImpl.Cancellation cancellation;
    private final Function<EmbeddedDocument, R> embeddedMessage;
    private final long stallNanos;
    private boolean closed;
    private int sent;

    /**
     * @param observer        the call's observer; outside a gRPC call (a unit test's
     *                        observer) there is always room
     * @param embeddedMessage wraps one embedded document in the call's response message
     */
    StreamingReply(StreamObserver<R> observer, TikaGrpcV2ServerImpl.Cancellation cancellation,
                   long stallMillis, Function<EmbeddedDocument, R> embeddedMessage) {
        this.observer = observer;
        this.call = observer instanceof ServerCallStreamObserver<R> c ? c : null;
        this.cancellation = cancellation;
        this.embeddedMessage = embeddedMessage;
        this.stallNanos = TimeUnit.MILLISECONDS.toNanos(stallMillis);
    }

    @Override
    public void onEmbedded(Metadata embedded) throws InterruptedException {
        if (closed || cancellation.isCancelled()) {
            return;
        }
        if (!awaitRoom()) {
            return;
        }
        observer.onNext(embeddedMessage.apply(DocumentBuilder.buildEmbedded(embedded)));
        sent++;
    }

    /** Sends what the worker did not stream, in order, as {@link #onEmbedded} would. */
    void sendRemaining(List<Metadata> embedded) {
        try {
            for (Metadata m : embedded) {
                onEmbedded(m);
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    /**
     * Waits until gRPC has room for another message. Returns {@code false} when the call was
     * cancelled, or the client left no room for {@code stallMillis}; the call is then closed
     * with {@code RESOURCE_EXHAUSTED}.
     */
    private boolean awaitRoom() throws InterruptedException {
        if (call == null || call.isReady()) {
            return true;
        }
        long start = System.nanoTime();
        long pause = TimeUnit.MILLISECONDS.toNanos(1);
        while (!call.isReady()) {
            if (call.isCancelled() || cancellation.isCancelled()) {
                return false;
            }
            if (System.nanoTime() - start > stallNanos) {
                long millis = TimeUnit.NANOSECONDS.toMillis(stallNanos);
                LOG.warn("closing a streaming call: the client read nothing for {} ms after"
                        + " {} embedded documents", millis, sent);
                onError(Status.RESOURCE_EXHAUSTED
                        .withDescription("the client read nothing for " + millis + " ms; "
                                + sent + " embedded documents were sent")
                        .asRuntimeException());
                return false;
            }
            TimeUnit.NANOSECONDS.sleep(pause);
            pause = Math.min(pause * 2, MAX_PAUSE_NANOS);
        }
        return true;
    }

    /** Whether the call was closed, so nothing more is sent. */
    boolean isClosed() {
        return closed;
    }

    /** Embedded documents sent so far. */
    int sent() {
        return sent;
    }

    @Override
    public void onNext(R value) {
        if (!closed) {
            observer.onNext(value);
        }
    }

    @Override
    public void onError(Throwable t) {
        if (!closed) {
            closed = true;
            observer.onError(t);
        }
    }

    @Override
    public void onCompleted() {
        if (!closed) {
            closed = true;
            observer.onCompleted();
        }
    }
}
