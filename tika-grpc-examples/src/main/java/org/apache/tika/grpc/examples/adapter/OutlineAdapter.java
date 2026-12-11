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
package org.apache.tika.grpc.examples.adapter;

import java.util.Set;

import com.fasterxml.jackson.databind.JsonNode;
import io.grpc.MethodDescriptor;

import org.apache.tika.grpc.adapter.AdapterContribution;
import org.apache.tika.grpc.adapter.AdapterRequest;
import org.apache.tika.grpc.adapter.ExternalParserAdapter;
import org.apache.tika.grpc.examples.outline.v1.OutlineRequest;
import org.apache.tika.grpc.examples.outline.v1.OutlineResponse;
import org.apache.tika.grpc.examples.outline.v1.OutlineServiceGrpc;
import org.apache.tika.grpc.examples.outline.v1.Section;
import org.apache.tika.metadata.Metadata;
import org.apache.tika.metadata.Property;
import org.apache.tika.metadata.TikaCoreProperties;
import org.apache.tika.mime.MediaType;

/**
 * The adapter of the example: maps {@link OutlineServer}'s reply into tika-grpc's
 * Document. Each section becomes a child document {@code /section-N} whose title is the
 * heading, and the parent gets {@code outline:sections} and {@code outline:words}.
 * <p>
 * Installing it is the jar on tika-grpc's classpath (this class is listed in
 * {@code META-INF/services/org.apache.tika.grpc.adapter.ExternalParserAdapter}) and an
 * entry in the server's config:
 * <pre>
 * "grpc": { "externalParsers": [
 *   { "producerId": "outline", "target": "localhost:50070", "plaintext": true,
 *     "options": { "maxSections": 100 } } ] }
 * </pre>
 */
public class OutlineAdapter implements ExternalParserAdapter<OutlineRequest, OutlineResponse> {

    public static final String PRODUCER_ID = "outline";

    /*
     * Declaring the keys as typed Properties is what makes them arrive in the Document as
     * integers rather than strings: the mapper types a key by its declared Property.
     */
    static final Property SECTIONS = Property.externalInteger("outline:sections");
    static final Property WORDS = Property.externalInteger("outline:words");
    static final Property LINE = Property.externalInteger("outline:line");

    @Override
    public String producerId() {
        return PRODUCER_ID;
    }

    @Override
    public Set<MediaType> supportedTypes() {
        return Set.of(MediaType.TEXT_PLAIN);
    }

    @Override
    public MethodDescriptor<OutlineRequest, OutlineResponse> method() {
        return OutlineServiceGrpc.getOutlineMethod();
    }

    @Override
    public String keyPrefix() {
        return "outline:";
    }

    /** One option, {@code maxSections}, a positive integer; anything else stops the server. */
    @Override
    public void validateOptions(JsonNode options) {
        options.fieldNames().forEachRemaining(name -> {
            JsonNode value = options.get(name);
            if (!name.equals("maxSections") || !value.canConvertToInt() || value.asInt() < 1) {
                throw new IllegalArgumentException(
                        "outline takes only a positive integer 'maxSections', got: " + name
                                + "=" + value);
            }
        });
    }

    @Override
    public OutlineRequest buildRequest(AdapterRequest request) {
        return OutlineRequest.newBuilder()
                .setText(request.content())
                .setMaxSections(request.options().path("maxSections").asInt(0))
                .build();
    }

    @Override
    public AdapterContribution map(OutlineResponse reply, AdapterRequest request) {
        AdapterContribution.Builder contribution = request.contribution()
                .reportedChildren(reply.getSectionsCount())
                .parentKey(WORDS.getName(), Long.toString(reply.getWords()));
        for (int i = 0; i < reply.getSectionsCount(); i++) {
            Section section = reply.getSections(i);
            Metadata child = new Metadata();
            child.set(TikaCoreProperties.TITLE, section.getHeading());
            child.set(WORDS, Long.toString(section.getWords()));
            child.set(LINE, Integer.toString(section.getLine()));
            contribution.addChild("/section-" + (i + 1), child);
        }
        if (reply.getStoppedEarly()) {
            // what was read is kept, and the slot says the list is not the whole text
            contribution.partialFailure("stopped after maxSections="
                    + request.options().path("maxSections").asInt() + " sections");
        } else {
            contribution.parentKey(SECTIONS.getName(),
                    Integer.toString(reply.getSectionsCount()));
        }
        return contribution.build();
    }
}
