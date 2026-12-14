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
import java.io.InputStream;
import java.util.function.Supplier;

import org.xml.sax.SAXException;

import org.apache.tika.exception.TikaException;
import org.apache.tika.extractor.EmbeddedDocumentExtractor;
import org.apache.tika.extractor.EmbeddedDocumentUtil;
import org.apache.tika.io.TikaInputStream;
import org.apache.tika.metadata.Metadata;
import org.apache.tika.parser.ParseContext;
import org.apache.tika.sax.XHTMLContentHandler;

/**
 * What {@link GrpcParser#map} writes into: the parsed document's metadata, its text, and the
 * documents inside it.
 */
public final class GrpcParserOutput {

    private static final byte[] NO_BYTES = new byte[0];

    private final Metadata metadata;
    private final ParseContext context;
    private final XHTMLContentHandler xhtml;
    private EmbeddedDocumentExtractor extractor;
    private Object state;

    GrpcParserOutput(Metadata metadata, ParseContext context, XHTMLContentHandler xhtml) {
        this.metadata = metadata;
        this.context = context;
        this.xhtml = xhtml;
    }

    /** The parsed document's metadata. */
    public Metadata metadata() {
        return metadata;
    }

    /** The parse's context, for a parser that reads per-request settings from it. */
    public ParseContext context() {
        return context;
    }

    /**
     * This document's state, for a parser whose replies continue one another, such as a record
     * whose bytes arrive over several replies. Created by {@code initial} on first use.
     */
    @SuppressWarnings("unchecked")
    public <S> S state(Supplier<S> initial) {
        if (state == null) {
            state = initial.get();
        }
        return (S) state;
    }

    /** A new, empty metadata object for an embedded document. */
    public Metadata newMetadata() {
        return Metadata.newInstance(context);
    }

    /** Adds a paragraph of the document's text. */
    public void text(String text) throws SAXException {
        xhtml.element("p", text);
    }

    /**
     * Adds a document found inside this one, and has Tika parse its content as it parses any
     * embedded document: detected, parsed by the parser for its type, and listed after this
     * document by the recursive parser. Skipped when the parse is configured not to parse
     * embedded documents.
     *
     * @param embedded the embedded document's metadata, from {@link #newMetadata()}
     * @param content  its bytes
     */
    public void embedded(Metadata embedded, InputStream content)
            throws IOException, SAXException, TikaException {
        parseEmbedded(embedded, TikaInputStream.get(content));
    }

    /** Adds a document found inside this one that has metadata and no content. */
    public void embedded(Metadata embedded) throws IOException, SAXException, TikaException {
        parseEmbedded(embedded, TikaInputStream.get(NO_BYTES));
    }

    private void parseEmbedded(Metadata embedded, TikaInputStream content)
            throws IOException, SAXException, TikaException {
        if (extractor == null) {
            extractor = EmbeddedDocumentUtil.getEmbeddedDocumentExtractor(context);
        }
        try (TikaInputStream tis = content) {
            if (extractor.shouldParseEmbedded(embedded, context)) {
                extractor.parseEmbedded(tis, xhtml, embedded, context, true);
            }
        }
    }
}
