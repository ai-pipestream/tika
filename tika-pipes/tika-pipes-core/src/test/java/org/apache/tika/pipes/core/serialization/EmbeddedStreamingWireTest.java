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

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.ByteArrayInputStream;

import org.junit.jupiter.api.Test;

import org.apache.tika.metadata.Metadata;
import org.apache.tika.parser.ParseContext;
import org.apache.tika.pipes.api.FetchEmitTuple;
import org.apache.tika.pipes.api.ParseMode;
import org.apache.tika.pipes.api.emitter.EmitKey;
import org.apache.tika.pipes.api.fetcher.FetchKey;
import org.apache.tika.pipes.core.EmbeddedResultListener;
import org.apache.tika.pipes.core.fetcher.StreamedBytes;

/** The listener and streamed bytes stay in the client; the worker only gets flags. */
public class EmbeddedStreamingWireTest {

    private static FetchEmitTuple tuple(EmbeddedResultListener listener) {
        ParseContext ctx = new ParseContext();
        ctx.set(ParseMode.class, ParseMode.RMETA);
        ctx.set(EmbeddedResultListener.class, listener);
        return new FetchEmitTuple("t", new FetchKey("f", "doc"), EmitKey.NO_EMIT,
                new Metadata(), ctx);
    }

    @Test
    public void aListenerSetsTheFlagAndStaysBehind() throws Exception {
        FetchEmitTuple t = tuple(embedded -> { });
        PipesRequest request = PipesRequest.of(t);
        assertTrue(request.isStreamEmbedded());
        assertNull(request.getTuple().getParseContext().get(EmbeddedResultListener.class));
        // the caller's live context is untouched
        assertNotNull(t.getParseContext().get(EmbeddedResultListener.class));

        PipesRequest back = JsonPipesIpc.fromBytes(JsonPipesIpc.toBytes(request),
                PipesRequest.class);
        assertTrue(back.isStreamEmbedded());
        assertNull(back.getInlineBytes());
    }

    @Test
    public void noListenerNoFlag() throws Exception {
        PipesRequest request = PipesRequest.of(tuple(null));
        assertFalse(request.isStreamEmbedded());
        assertFalse(JsonPipesIpc.fromBytes(JsonPipesIpc.toBytes(request), PipesRequest.class)
                .isStreamEmbedded());
    }

    @Test
    public void streamedBytesSetTheFlagAndStayBehind() throws Exception {
        FetchEmitTuple t = tuple(null);
        t.getParseContext().set(StreamedBytes.class,
                new StreamedBytes(new ByteArrayInputStream(new byte[]{1, 2, 3})));
        PipesRequest request = PipesRequest.of(t);
        assertTrue(request.isStreamedBytes());
        assertNull(request.getTuple().getParseContext().get(StreamedBytes.class));
        assertNotNull(t.getParseContext().get(StreamedBytes.class));

        PipesRequest back = JsonPipesIpc.fromBytes(JsonPipesIpc.toBytes(request),
                PipesRequest.class);
        assertTrue(back.isStreamedBytes());
        assertFalse(back.isStreamEmbedded());
        assertNull(back.getInlineBytes());
        assertFalse(JsonPipesIpc.fromBytes(JsonPipesIpc.toBytes(PipesRequest.of(tuple(null))),
                PipesRequest.class).isStreamedBytes());
    }
}
