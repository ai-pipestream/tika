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

import java.io.IOException;
import java.util.Set;

import com.google.protobuf.ByteString;
import io.grpc.Channel;
import io.grpc.MethodDescriptor;
import org.example.sections.v1.Section;
import org.example.sections.v1.SectionServiceGrpc;
import org.example.sections.v1.SplitStreamRequest;
import org.xml.sax.SAXException;

import org.apache.tika.exception.TikaException;
import org.apache.tika.grpc.parser.GrpcParser;
import org.apache.tika.grpc.parser.GrpcParserOutput;
import org.apache.tika.io.TikaInputStream;
import org.apache.tika.metadata.Metadata;
import org.apache.tika.mime.MediaType;

/** A plugin on a bidi-streaming method: the document goes up in chunks, sections come back. */
public class StreamingSectionsParser implements GrpcParser<SplitStreamRequest, Section> {

    /** Small, so a test document takes many requests. */
    static final int CHUNK_BYTES = 64;

    @Override
    public Set<MediaType> types() {
        return Set.of(MediaType.text("x-sections-stream"));
    }

    @Override
    public MethodDescriptor<SplitStreamRequest, Section> method() {
        return SectionServiceGrpc.getSplitStreamMethod();
    }

    @Override
    public String target() {
        return SectionsServer.NAME;
    }

    @Override
    public Channel channel() {
        return SectionsServer.channel();
    }

    @Override
    public void send(TikaInputStream stream, Metadata metadata,
                     Requests<SplitStreamRequest> requests) throws IOException {
        byte[] buffer = new byte[CHUNK_BYTES];
        int n;
        while ((n = stream.read(buffer)) != -1) {
            requests.send(SplitStreamRequest.newBuilder()
                    .setChunk(ByteString.copyFrom(buffer, 0, n)).build());
        }
    }

    @Override
    public void map(Section reply, GrpcParserOutput out)
            throws IOException, SAXException, TikaException {
        Integer count = out.metadata().getInt(SectionsParser.SECTIONS);
        out.metadata().set(SectionsParser.SECTIONS, count == null ? 1 : count + 1);
        SectionsParser.section(reply, out);
    }
}
