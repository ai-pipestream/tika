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
package org.example.sections;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.Set;

import com.google.protobuf.ByteString;
import io.grpc.Channel;
import io.grpc.MethodDescriptor;
import org.example.sections.v1.Section;
import org.example.sections.v1.SectionServiceGrpc;
import org.example.sections.v1.SplitRequest;
import org.example.sections.v1.SplitResponse;
import org.xml.sax.SAXException;

import org.apache.tika.exception.TikaException;
import org.apache.tika.grpc.parser.GrpcParser;
import org.apache.tika.grpc.parser.GrpcParserOutput;
import org.apache.tika.io.TikaInputStream;
import org.apache.tika.metadata.Metadata;
import org.apache.tika.metadata.Property;
import org.apache.tika.metadata.TikaCoreProperties;
import org.apache.tika.mime.MediaType;

/** A plugin as a jar would ship it: the whole document in one request, one reply. */
public class SectionsParser implements GrpcParser<SplitRequest, SplitResponse> {

    public static final Property SECTIONS = Property.externalInteger("sections:count");
    public static final Property WORDS = Property.externalInteger("sections:words");

    @Override
    public Set<MediaType> types() {
        return Set.of(MediaType.text("x-sections"));
    }

    @Override
    public MethodDescriptor<SplitRequest, SplitResponse> method() {
        return SectionServiceGrpc.getSplitMethod();
    }

    @Override
    public String target() {
        return SectionsServer.NAME;
    }

    @Override
    public Channel channel() {
        return SectionsServer.channel();
    }

    // tag::unary[]
    @Override
    public void send(TikaInputStream stream, Metadata metadata, Requests<SplitRequest> requests)
            throws IOException {
        requests.send(SplitRequest.newBuilder().setText(ByteString.readFrom(stream)).build());
    }

    @Override
    public void map(SplitResponse reply, GrpcParserOutput out)
            throws IOException, SAXException, TikaException {
        out.metadata().set(SECTIONS, reply.getSectionsCount());
        for (Section section : reply.getSectionsList()) {
            section(section, out);
        }
    }
    // end::unary[]

    // tag::section[]
    static void section(Section section, GrpcParserOutput out)
            throws IOException, SAXException, TikaException {
        out.text(section.getHeading());
        Metadata child = out.newMetadata();
        child.set(TikaCoreProperties.TITLE, section.getHeading());
        child.set(TikaCoreProperties.RESOURCE_NAME_KEY, section.getHeading() + ".txt");
        child.set(WORDS, section.getWords());
        out.embedded(child,
                new ByteArrayInputStream(section.getBody().getBytes(StandardCharsets.UTF_8)));
    }
    // end::section[]
}
