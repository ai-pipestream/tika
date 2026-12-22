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

import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.UnaryOperator;

import org.xml.sax.ContentHandler;
import org.xml.sax.SAXException;

import org.apache.tika.config.ParseTimeout;
import org.apache.tika.metadata.Metadata;
import org.apache.tika.metadata.TikaCoreProperties;
import org.apache.tika.parser.ParseContext;
import org.apache.tika.parser.RecursiveParserWrapper;
import org.apache.tika.sax.ContentHandlerFactory;
import org.apache.tika.sax.RecursiveParserWrapperHandler;

/**
 * Hands embedded documents from the parse to the connection handler one at a time, for a
 * request that asked for them that way. The parse thread puts each finished document here;
 * the connection handler takes them off and writes them to the client. The queue is small,
 * so a client that reads slowly holds the parse back instead of letting documents pile up.
 */
final class EmbeddedStream {

    static final int CAPACITY = 16;

    // wakes a reader that is waiting when the parse ends
    private static final Metadata END = new Metadata();

    private final ArrayBlockingQueue<Metadata> queue = new ArrayBlockingQueue<>(CAPACITY);
    private volatile boolean ended;
    private final ParseContext parseContext;
    private final UnaryOperator<Metadata> prepare;

    /**
     * @param prepare runs on each document before it is queued, on the parse thread: the
     *                steps the emit path runs on the whole list (inference, the metadata
     *                filter). A {@code null} result drops the document.
     */
    EmbeddedStream(ParseContext parseContext, UnaryOperator<Metadata> prepare) {
        this.parseContext = parseContext;
        this.prepare = prepare;
    }

    /** Queues one document, waiting for room. A document taken by the client is progress. */
    void put(Metadata embedded) throws InterruptedException {
        Metadata prepared = prepare.apply(embedded);
        if (prepared != null) {
            queue.put(prepared);
        }
        ParseTimeout.checkpoint(parseContext);
    }

    /** No document follows: a wait for the next one ends now, and later ones do not start. */
    void end() {
        // set first: a full queue refuses the marker, and its reader may be about to wait again
        ended = true;
        queue.offer(END);
    }

    Metadata poll() {
        return unlessEnd(queue.poll());
    }

    Metadata poll(long timeout, TimeUnit unit) throws InterruptedException {
        return unlessEnd(queue.poll(ended ? 0 : timeout, unit));
    }

    private static Metadata unlessEnd(Metadata next) {
        return next == END ? null : next;
    }

    /**
     * A {@link RecursiveParserWrapperHandler} that passes each embedded document to the
     * stream as it ends and keeps only the container, so the result's metadata list holds the
     * container alone.
     * <p>
     * The whole-list handler writes {@code tk:final-embedded-resource-path} once the parse is
     * over, from every document's final name. This one writes it as each document ends, from
     * the names known then: its own and those of the documents above it. The two agree unless
     * a document above it is renamed after its children end, or has no name of its own; in
     * the second case the path is left out.
     */
    static final class Handler extends RecursiveParserWrapperHandler {

        private final EmbeddedStream stream;
        // documents that have started and not ended, by embedded id
        private final Map<String, Metadata> open = new HashMap<>();
        // final names of the documents that have ended, by embedded id
        private final Map<String, String> names = new HashMap<>();
        // numbers nameless documents in the order they end, as the whole-list handler does
        private final AtomicInteger unknownCount = new AtomicInteger();

        Handler(ContentHandlerFactory contentHandlerFactory, EmbeddedStream stream) {
            super(contentHandlerFactory);
            this.stream = stream;
        }

        @Override
        public void startEmbeddedDocument(ContentHandler contentHandler, Metadata metadata)
                throws SAXException {
            super.startEmbeddedDocument(contentHandler, metadata);
            String id = metadata.get(TikaCoreProperties.EMBEDDED_ID);
            if (id != null) {
                open.put(id, metadata);
            }
        }

        @Override
        public void endEmbeddedDocument(ContentHandler contentHandler, Metadata metadata)
                throws SAXException {
            String id = metadata.get(TikaCoreProperties.EMBEDDED_ID);
            if (id != null) {
                open.remove(id);
            }
            int before = metadataList.size();
            super.endEmbeddedDocument(contentHandler, metadata);
            if (metadataList.size() == before) {
                return;
            }
            Metadata embedded = metadataList.remove(metadataList.size() - 1);
            if (id != null) {
                names.put(id, RecursiveParserWrapper.getResourceName(embedded, unknownCount));
            }
            String finalPath = finalPath(embedded);
            if (finalPath != null) {
                embedded.set(TikaCoreProperties.FINAL_EMBEDDED_RESOURCE_PATH, finalPath);
            }
            try {
                stream.put(embedded);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new SAXException("interrupted while handing on an embedded document", e);
            }
        }

        private String finalPath(Metadata embedded) {
            String idPath = embedded.get(TikaCoreProperties.EMBEDDED_ID_PATH);
            if (idPath == null) {
                return null;
            }
            if (idPath.startsWith("/")) {
                idPath = idPath.substring(1);
            }
            StringBuilder path = new StringBuilder();
            for (String id : idPath.split("/")) {
                String name = names.get(id);
                if (name == null) {
                    name = nameSoFar(open.get(id));
                }
                if (name == null) {
                    return null;
                }
                path.append('/').append(name);
            }
            return path.toString();
        }

        /**
         * The name of a document that has not ended, when it has one of its own; a nameless
         * document is numbered only when it ends.
         */
        private static String nameSoFar(Metadata metadata) {
            if (metadata == null) {
                return null;
            }
            if (metadata.get(TikaCoreProperties.RESOURCE_NAME_KEY) == null
                    && metadata.get(TikaCoreProperties.INTERNAL_PATH) == null
                    && metadata.get(TikaCoreProperties.EMBEDDED_RELATIONSHIP_ID) == null
                    && metadata.get(TikaCoreProperties.VERSION_NUMBER) == null) {
                return null;
            }
            // has a name, so the counter is not used
            return RecursiveParserWrapper.getResourceName(metadata, new AtomicInteger());
        }
    }
}
