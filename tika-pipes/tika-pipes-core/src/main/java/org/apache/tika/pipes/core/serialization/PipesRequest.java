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
package org.apache.tika.pipes.core.serialization;

import org.apache.tika.parser.ParseContext;
import org.apache.tika.pipes.api.FetchEmitTuple;
import org.apache.tika.pipes.core.EmbeddedResultListener;
import org.apache.tika.pipes.core.fetcher.InlineBytes;
import org.apache.tika.pipes.core.fetcher.StreamedBytes;

/**
 * The NEW_REQUEST envelope on the parent-to-child IPC: the tuple, plus the optional inline
 * document payload beside it. Bytes are data, not tuple state -- a {@link FetchEmitTuple} and
 * its ParseContext are never serialized with content in them ({@code FetchEmitTupleSerializer}
 * refuses loudly if an {@link InlineBytes} slips through).
 * <p>
 * {@link #of} lifts the payload out of the caller's context on the parent;
 * {@link #applyTo} plants it into the worker's merged context on the child, where
 * {@link org.apache.tika.pipes.core.fetcher.BytesFetcher} reads it.
 */
public final class PipesRequest {

    /** Wire name of the payload field; not a FetchEmitTuple field. */
    static final String INLINE_BYTES = "inlineBytes";

    static final String TUPLE = "tuple";

    /** Wire name of the flag that asks for embedded documents one at a time. */
    static final String STREAM_EMBEDDED = "streamEmbedded";

    /** Wire name of the flag that says the document's bytes follow in CONTENT frames. */
    static final String STREAMED_BYTES = "streamedBytes";

    private final FetchEmitTuple tuple;
    private final byte[] inlineBytes;
    private final boolean streamEmbedded;
    private final boolean streamedBytes;

    PipesRequest(FetchEmitTuple tuple, byte[] inlineBytes) {
        this(tuple, inlineBytes, false, false);
    }

    PipesRequest(FetchEmitTuple tuple, byte[] inlineBytes, boolean streamEmbedded,
                 boolean streamedBytes) {
        this.tuple = tuple;
        this.inlineBytes = inlineBytes;
        this.streamEmbedded = streamEmbedded;
        this.streamedBytes = streamedBytes;
    }

    /**
     * Wraps {@code t} for the wire, lifting any {@link InlineBytes} out of its ParseContext.
     * The caller's live context is never mutated; the stripped copy exists only for
     * serialization.
     */
    public static PipesRequest of(FetchEmitTuple t) {
        ParseContext ctx = t.getParseContext();
        InlineBytes inline = ctx == null ? null : ctx.get(InlineBytes.class);
        boolean stream = ctx != null && ctx.get(EmbeddedResultListener.class) != null;
        boolean streamed = ctx != null && ctx.get(StreamedBytes.class) != null;
        if (inline == null && !stream && !streamed) {
            return new PipesRequest(t, null);
        }
        // the listener and the stream live in this JVM; the worker only learns that they exist
        ParseContext copy = new ParseContext();
        copy.copyFrom(ctx);
        copy.set(InlineBytes.class, null);
        copy.set(EmbeddedResultListener.class, null);
        copy.set(StreamedBytes.class, null);
        FetchEmitTuple stripped = new FetchEmitTuple(t.getId(), t.getFetchKey(), t.getEmitKey(),
                t.getMetadata(), copy, t.getOnParseException(), t.getPresetName());
        return new PipesRequest(stripped, inline == null ? null : inline.getBytes(), stream,
                inline == null && streamed);
    }

    /** Plants the payload into the worker's context for BytesFetcher; no-op without one. */
    public void applyTo(ParseContext mergedContext) {
        if (inlineBytes != null) {
            mergedContext.set(InlineBytes.class, new InlineBytes(inlineBytes));
        }
    }

    public FetchEmitTuple getTuple() {
        return tuple;
    }

    public byte[] getInlineBytes() {
        return inlineBytes;
    }

    /** Whether the client waits for each embedded document on its own. */
    public boolean isStreamEmbedded() {
        return streamEmbedded;
    }

    /**
     * Whether the document's bytes are pulled from the parent in CONTENT frames as the
     * worker reads them. Inline bytes win when a caller sets both.
     */
    public boolean isStreamedBytes() {
        return streamedBytes;
    }
}
