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
package org.apache.tika.grpc.parser;

import java.io.IOException;
import java.util.Set;

import com.google.protobuf.Message;
import io.grpc.Channel;
import io.grpc.MethodDescriptor;
import org.xml.sax.ContentHandler;
import org.xml.sax.SAXException;

import org.apache.tika.exception.TikaException;
import org.apache.tika.io.TikaInputStream;
import org.apache.tika.metadata.Metadata;
import org.apache.tika.mime.MediaType;
import org.apache.tika.parser.ParseContext;
import org.apache.tika.parser.Parser;

/**
 * A Tika parser whose work is done by a gRPC service.
 * <p>
 * Implement this interface in a jar that also carries the service's generated stubs, list the
 * class in {@code META-INF/services/org.apache.tika.parser.Parser}, and put the jar on Tika's
 * classpath (or in the {@code tika.extras.dir} directory). Tika then routes every document of
 * {@link #types()} to the service, in tika-app, tika-server, tika-grpc and pipes alike. A parser
 * outside the {@code org.apache.tika} packages takes precedence over Tika's own parser for the
 * same type.
 * <p>
 * Tika never sees the service's .proto files. It knows the request and reply only as
 * {@link Message}s and the call only as the {@link #method()} the stubs describe, which may be
 * unary or streaming in either direction. The implementation does the two things that depend on
 * the service: {@link #send} turns the document's bytes into requests, and {@link #map} turns
 * each reply into Tika metadata, text and embedded documents, the way any Tika parser does.
 * <p>
 * Requests are sent on their own thread while replies are mapped on the parsing thread. Tika
 * asks the service for the next reply only after {@link #map} has returned, so a slow mapping
 * (or a slow parse of an embedded document) slows the service down instead of filling memory.
 * <p>
 * Declare every key the parser writes as a typed {@link org.apache.tika.metadata.Property}
 * (say {@code Property.externalInteger("warc:content-length")}): Tika types the values from
 * the declarations, also across a pipes fork.
 * <p>
 * One instance parses many documents, from several threads at once, so an implementation must
 * be stateless or thread-safe.
 *
 * @param <ReqT>  the service's request message
 * @param <RespT> the service's reply message
 */
public interface GrpcParser<ReqT extends Message, RespT extends Message> extends Parser {

    /** The media types this parser handles, without parameters. */
    Set<MediaType> types();

    /** The method to call, from the jar's generated stubs ({@code XxxGrpc.getYyyMethod()}). */
    MethodDescriptor<ReqT, RespT> method();

    /**
     * Where the service listens, as a gRPC target such as {@code localhost:50060} or
     * {@code dns:///fastwarc:50060}. Used by the default {@link #channel()}.
     */
    String target();

    /**
     * Sends one document to the service. A unary or server-streaming method takes exactly one
     * request. A client- or bidi-streaming method takes as many as the implementation sends;
     * {@link Requests#send} waits until the transport can take the next one, so a large
     * document can be sent in chunks without being read into memory.
     *
     * @param stream   the document
     * @param metadata what Tika knows about it so far, such as its resource name and type
     * @param requests where to send the requests
     */
    void send(TikaInputStream stream, Metadata metadata, Requests<ReqT> requests)
            throws IOException, TikaException;

    /**
     * Maps one reply into the parsed document. Called for each reply, in order, on the thread
     * that called {@link #parse}.
     *
     * @param reply the reply
     * @param out   the document's metadata, text and embedded documents
     */
    void map(RespT reply, GrpcParserOutput out) throws IOException, SAXException, TikaException;

    /**
     * The channel to call {@link #method()} on: by default one shared, plaintext channel per
     * {@link #target()}. Override it for TLS, credentials or another transport.
     */
    default Channel channel() {
        return GrpcChannels.get(target());
    }

    /** How long one document's call may take, in milliseconds. Five minutes by default. */
    default long deadlineMillis() {
        return 300_000L;
    }

    @Override
    default Set<MediaType> getSupportedTypes(ParseContext context) {
        return types();
    }

    @Override
    default void parse(TikaInputStream stream, ContentHandler handler, Metadata metadata,
                       ParseContext context) throws IOException, SAXException, TikaException {
        GrpcParserCall.run(this, stream, handler, metadata, context);
    }

    /**
     * Where {@link #send} sends requests.
     *
     * @param <ReqT> the service's request message
     */
    interface Requests<ReqT> {

        /**
         * Sends one request, waiting until the transport can take it.
         *
         * @throws IOException when the call has already ended, such as when the service
         *                     rejected an earlier request; the parse then fails with the
         *                     service's status
         */
        void send(ReqT request) throws IOException;
    }
}
