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
package org.apache.tika.pipes.core.fetcher;

import java.io.InputStream;

/**
 * Document bytes the forked worker reads as it parses, for callers whose content is still
 * arriving or too big to hold twice. Nothing is written to disk on either side.
 * <p>
 * On the parent, the caller sets one around its own stream and selects
 * {@link BytesFetcher#FETCHER_ID}. The pipes client reads that stream only when the worker
 * asks for the next piece, so a slow parse slows the reads and nothing piles up. In the
 * worker, {@link BytesFetcher} gets one whose stream pulls those pieces over the IPC.
 * <p>
 * In-process only, like {@link InlineBytes}: the request carries only a flag saying the
 * bytes will be streamed. The stream may be read once, so a request whose worker crashes
 * cannot be retried with the same bytes.
 */
public final class StreamedBytes {

    private final InputStream stream;

    public StreamedBytes(InputStream stream) {
        this.stream = stream;
    }

    public InputStream getStream() {
        return stream;
    }
}
