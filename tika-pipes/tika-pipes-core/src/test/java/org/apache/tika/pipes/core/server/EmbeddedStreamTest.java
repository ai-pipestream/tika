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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import org.junit.jupiter.api.Test;
import org.xml.sax.ContentHandler;

import org.apache.tika.config.ExceptionReporting;
import org.apache.tika.metadata.HttpHeaders;
import org.apache.tika.metadata.Metadata;
import org.apache.tika.metadata.TikaCoreProperties;
import org.apache.tika.parser.ParseContext;
import org.apache.tika.pipes.core.emitter.EmitDataImpl;
import org.apache.tika.pipes.core.protocol.PipesMessage;
import org.apache.tika.pipes.core.protocol.PipesMessageType;
import org.apache.tika.pipes.core.serialization.JsonPipesIpc;
import org.apache.tika.sax.BasicContentHandlerFactory;
import org.apache.tika.sax.RecursiveParserWrapperHandler;

public class EmbeddedStreamTest {

    @Test
    void theHandlerPassesEachEmbeddedDocumentOnAndKeepsTheContainer() throws Exception {
        EmbeddedStream stream = new EmbeddedStream(new ParseContext(), m -> m);
        EmbeddedStream.Handler handler = new EmbeddedStream.Handler(
                new BasicContentHandlerFactory(BasicContentHandlerFactory.HANDLER_TYPE.TEXT, -1),
                stream);
        for (String name : List.of("a.txt", "b.txt")) {
            Metadata embedded = new Metadata();
            embedded.set(TikaCoreProperties.EMBEDDED_RESOURCE_PATH, "/" + name);
            ContentHandler text = handler.createHandler();
            handler.startEmbeddedDocument(text, embedded);
            text.characters(name.toCharArray(), 0, name.length());
            handler.endEmbeddedDocument(text, embedded);
        }
        Metadata container = new Metadata();
        container.set(TikaCoreProperties.TITLE, "container");
        handler.endDocument(handler.createHandler(), container);

        assertEquals(1, handler.getMetadataList().size());
        assertEquals("container", handler.getMetadataList().get(0).get(TikaCoreProperties.TITLE));
        Metadata first = stream.poll(1, TimeUnit.SECONDS);
        Metadata second = stream.poll();
        assertEquals("/a.txt", first.get(TikaCoreProperties.EMBEDDED_RESOURCE_PATH));
        assertEquals("a.txt", first.get(TikaCoreProperties.TIKA_CONTENT).trim());
        assertEquals("/b.txt", second.get(TikaCoreProperties.EMBEDDED_RESOURCE_PATH));
        assertNull(stream.poll());
    }

    @Test
    void finalPathsMatchTheWholeListWhereTheNamesAreKnown() throws Exception {
        BasicContentHandlerFactory factory =
                new BasicContentHandlerFactory(BasicContentHandlerFactory.HANDLER_TYPE.TEXT, -1);
        RecursiveParserWrapperHandler whole = new RecursiveParserWrapperHandler(factory);
        EmbeddedStream stream = new EmbeddedStream(new ParseContext(), m -> m);
        EmbeddedStream.Handler streaming = new EmbeddedStream.Handler(factory, stream);
        for (RecursiveParserWrapperHandler handler : List.of(whole, streaming)) {
            // a named archive holding a nameless document, then a nameless document holding
            // a named one
            Metadata outer = start(handler, "1", "/1", "outer.zip");
            end(handler, start(handler, "2", "/1/2", null));
            end(handler, outer);
            Metadata nameless = start(handler, "3", "/3", null);
            end(handler, start(handler, "4", "/3/4", "inner.txt"));
            end(handler, nameless);
            handler.endDocument(handler.createHandler(), new Metadata());
        }
        Map<String, String> expected = new HashMap<>();
        for (Metadata m : whole.getMetadataList()) {
            if (m.get(TikaCoreProperties.EMBEDDED_ID) != null) {
                expected.put(m.get(TikaCoreProperties.EMBEDDED_ID),
                        m.get(TikaCoreProperties.FINAL_EMBEDDED_RESOURCE_PATH));
            }
        }
        Map<String, String> streamed = new HashMap<>();
        for (Metadata m = stream.poll(); m != null; m = stream.poll()) {
            streamed.put(m.get(TikaCoreProperties.EMBEDDED_ID),
                    m.get(TikaCoreProperties.FINAL_EMBEDDED_RESOURCE_PATH));
        }
        assertEquals(4, streamed.size());
        assertEquals("/outer.zip", streamed.get("1"));
        for (String id : List.of("1", "2", "3")) {
            assertEquals(expected.get(id), streamed.get(id), "document " + id);
        }
        // its parent is numbered only when it ends, after this document has gone
        assertNull(streamed.get("4"));
    }

    private static Metadata start(RecursiveParserWrapperHandler handler, String id, String idPath,
                                  String name) throws Exception {
        Metadata metadata = new Metadata();
        metadata.set(TikaCoreProperties.EMBEDDED_ID, id);
        metadata.set(TikaCoreProperties.EMBEDDED_ID_PATH, idPath);
        metadata.set(HttpHeaders.CONTENT_TYPE, "text/plain");
        if (name != null) {
            metadata.set(TikaCoreProperties.RESOURCE_NAME_KEY, name);
        }
        handler.startEmbeddedDocument(handler.createHandler(), metadata);
        return metadata;
    }

    private static void end(RecursiveParserWrapperHandler handler, Metadata metadata)
            throws Exception {
        handler.endEmbeddedDocument(handler.createHandler(), metadata);
    }

    @Test
    void aDocumentTheFilterDropsIsNotQueued() throws Exception {
        EmbeddedStream stream = new EmbeddedStream(new ParseContext(),
                m -> "/drop".equals(m.get(TikaCoreProperties.EMBEDDED_RESOURCE_PATH)) ? null : m);
        Metadata drop = new Metadata();
        drop.set(TikaCoreProperties.EMBEDDED_RESOURCE_PATH, "/drop");
        Metadata keep = new Metadata();
        keep.set(TikaCoreProperties.EMBEDDED_RESOURCE_PATH, "/keep");
        stream.put(drop);
        stream.put(keep);
        assertEquals("/keep", stream.poll().get(TikaCoreProperties.EMBEDDED_RESOURCE_PATH));
        assertNull(stream.poll());
    }

    @Test
    void anEmbeddedFrameCarriesTheDocument() throws Exception {
        Metadata embedded = new Metadata();
        embedded.set(TikaCoreProperties.EMBEDDED_RESOURCE_PATH, "/page.html");
        embedded.set(TikaCoreProperties.TIKA_CONTENT, "hello");

        Metadata back = roundTrip(embedded, PipesMessage.MAX_PAYLOAD_BYTES);

        assertEquals("/page.html", back.get(TikaCoreProperties.EMBEDDED_RESOURCE_PATH));
        assertEquals("hello", back.get(TikaCoreProperties.TIKA_CONTENT));
    }

    @Test
    void anOversizedDocumentArrivesAsItsPathAndTheReason() throws Exception {
        Metadata embedded = new Metadata();
        embedded.set(TikaCoreProperties.EMBEDDED_RESOURCE_PATH, "/huge.txt");
        embedded.set(TikaCoreProperties.TIKA_CONTENT, "x".repeat(20_000));

        Metadata back = roundTrip(embedded, 4096);

        assertEquals("/huge.txt", back.get(TikaCoreProperties.EMBEDDED_RESOURCE_PATH));
        assertNull(back.get(TikaCoreProperties.TIKA_CONTENT));
        assertTrue(back.get(TikaCoreProperties.EMBEDDED_EXCEPTION)
                .contains("maxIpcPayloadBytes"));
    }

    private static Metadata roundTrip(Metadata embedded, int maxPayloadBytes) throws Exception {
        ByteArrayOutputStream wire = new ByteArrayOutputStream();
        ServerProtocolIO io = new ServerProtocolIO(
                new DataInputStream(new ByteArrayInputStream(new byte[0])),
                new DataOutputStream(wire), maxPayloadBytes, new ExceptionReporting());
        io.writeEmbedded("id", embedded);
        PipesMessage msg = PipesMessage.read(
                new DataInputStream(new ByteArrayInputStream(wire.toByteArray())));
        assertEquals(PipesMessageType.EMBEDDED_RESULT, msg.type());
        EmitDataImpl emitData = JsonPipesIpc.fromBytes(msg.payload(), EmitDataImpl.class);
        assertEquals(1, emitData.getMetadataList().size());
        return emitData.getMetadataList().get(0);
    }
}
