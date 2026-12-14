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
package ai.pipestream.tika.fastwarc;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.Date;
import java.util.Locale;
import java.util.Set;

import com.google.protobuf.ByteString;
import fastwarc.v1.Warc.HeaderBlock;
import fastwarc.v1.Warc.HeaderField;
import fastwarc.v1.Warc.RecordMetadata;
import fastwarc.v1.Warc.WarcRecordType;
import fastwarc.v1.WarcServiceGrpc;
import fastwarc.v1.WarcServiceOuterClass.AutoDecode;
import fastwarc.v1.WarcServiceOuterClass.ParseWarcConfig;
import fastwarc.v1.WarcServiceOuterClass.ParseWarcRequest;
import fastwarc.v1.WarcServiceOuterClass.ParseWarcResponse;
import fastwarc.v1.WarcServiceOuterClass.RecordError;
import io.grpc.MethodDescriptor;
import org.xml.sax.SAXException;

import org.apache.tika.exception.TikaException;
import org.apache.tika.grpc.parser.GrpcParser;
import org.apache.tika.grpc.parser.GrpcParserOutput;
import org.apache.tika.io.TikaInputStream;
import org.apache.tika.metadata.HttpHeaders;
import org.apache.tika.metadata.Metadata;
import org.apache.tika.metadata.Property;
import org.apache.tika.metadata.TikaCoreProperties;
import org.apache.tika.metadata.WARC;
import org.apache.tika.mime.MediaType;
import org.apache.tika.parser.warc.WARCParser;

/**
 * Parses WARC files with <a href="https://crates.io/crates/fastwarc-grpc">fastwarc-grpc</a>.
 * The archive is streamed to {@code ParseWarc} in chunks; each response or resource record
 * comes back as it is parsed and becomes an embedded document, which Tika then parses by its
 * own type (an HTML page, a PDF, ...). Record keys are the ones Tika's {@link WARCParser}
 * writes, plus typed {@code fastwarc:} keys.
 * <p>
 * The service is found at {@code FASTWARC_GRPC_TARGET} (environment) or
 * {@code -Dfastwarc.grpc.target}, by default {@code localhost:50060}.
 */
// tag::class[]
public class FastWarcParser implements GrpcParser<ParseWarcRequest, ParseWarcResponse> {
// end::class[]

    // tag::keys[]
    public static final String PREFIX = "fastwarc:";

    /** On the archive: how many records came back. */
    public static final Property RECORDS = Property.externalInteger(PREFIX + "records");

    public static final Property RECORD_TYPE = Property.externalText(PREFIX + "record-type");
    public static final Property RECORD_DATE = Property.externalDate(PREFIX + "record-date");
    /** Where the record starts in the uncompressed archive. */
    public static final Property STREAM_POS = Property.externalInteger(PREFIX + "stream-pos");
    public static final Property PAYLOAD_LENGTH =
            Property.externalInteger(PREFIX + "payload-length");
    /** Set when the payload was longer than {@link #maxPayloadBytes()} and was cut. */
    public static final Property PAYLOAD_TRUNCATED =
            Property.externalBoolean(PREFIX + "payload-truncated");
    // end::keys[]

    static final String DEFAULT_TARGET = "localhost:50060";
    static final int CHUNK_BYTES = 256 * 1024;
    static final int MAX_PAYLOAD_BYTES = 64 * 1024 * 1024;

    private static final Set<MediaType> TYPES =
            Set.of(MediaType.application("warc"), MediaType.application("warc+gz"));

    // tag::call[]
    @Override
    public Set<MediaType> types() {
        return TYPES;
    }

    @Override
    public MethodDescriptor<ParseWarcRequest, ParseWarcResponse> method() {
        return WarcServiceGrpc.getParseWarcMethod();
    }

    @Override
    public String target() {
        String target = System.getenv("FASTWARC_GRPC_TARGET");
        if (target == null || target.isBlank()) {
            target = System.getProperty("fastwarc.grpc.target", DEFAULT_TARGET);
        }
        return target;
    }
    // end::call[]

    @Override
    public long deadlineMillis() {
        return 30 * 60_000L;
    }

    /**
     * How much of a record's payload Tika keeps for parsing; the rest is dropped and the
     * record is marked {@link #PAYLOAD_TRUNCATED}. 64 MiB by default. One record's payload is
     * held in memory at a time.
     */
    protected int maxPayloadBytes() {
        return MAX_PAYLOAD_BYTES;
    }

    // tag::send[]
    @Override
    public void send(TikaInputStream stream, Metadata metadata,
                     Requests<ParseWarcRequest> requests) throws IOException {
        requests.send(ParseWarcRequest.newBuilder().setConfig(config()).build());
        byte[] buffer = new byte[CHUNK_BYTES];
        int n;
        while ((n = stream.read(buffer)) != -1) {
            requests.send(ParseWarcRequest.newBuilder()
                    .setChunk(ByteString.copyFrom(buffer, 0, n)).build());
        }
    }

    static ParseWarcConfig config() {
        return ParseWarcConfig.newBuilder()
                .addRecordTypes(WarcRecordType.WARC_RECORD_TYPE_RESPONSE)
                .addRecordTypes(WarcRecordType.WARC_RECORD_TYPE_RESOURCE)
                // Tika needs the page as the browser saw it, not gzip or brotli
                .setDecodeHttpPayload(AutoDecode.AUTO_DECODE_ALL)
                .setResponseBatchSize(64)
                .build();
    }
    // end::send[]

    // tag::map[]
    @Override
    public void map(ParseWarcResponse reply, GrpcParserOutput out)
            throws IOException, SAXException, TikaException {
        Record record = out.state(() -> new Record(maxPayloadBytes()));
        switch (reply.getKindCase()) {
            case BATCH:
                for (ParseWarcResponse item : reply.getBatch().getItemsList()) {
                    map(item, out);
                }
                break;
            case RECORD_START:
                record.start(reply.getRecordStart().getMetadata());
                break;
            case PAYLOAD_CHUNK:
                record.append(reply.getPayloadChunk().getData());
                break;
            case RECORD_END:
                if (record.metadata != null && !record.aborted) {
                    emit(record, out);
                }
                record.metadata = null;
                break;
            case RECORD_ERROR:
                RecordError error = reply.getRecordError();
                out.metadata().add(WARC.WARC_WARNING,
                        "at " + error.getStreamPos() + ": " + error.getMessage());
                if (!error.getRecoverable()) {
                    record.aborted = true;
                }
                break;
            default:
                break;
        }
    }
    // end::map[]

    // tag::emit[]
    private static void emit(Record record, GrpcParserOutput out)
            throws IOException, SAXException, TikaException {
        RecordMetadata r = record.metadata;
        Metadata m = out.newMetadata();
        for (HeaderField field : r.getWarcHeaders().getFieldsList()) {
            m.add(WARCParser.WARC_HEADER, name(field), field.getValue().toStringUtf8());
        }
        if (r.getHttpParsed() && r.hasHttpHeaders()) {
            http(r.getHttpHeaders(), m);
        }
        if (r.hasHttpContentType()) {
            String type = r.getHttpContentType()
                    + (r.hasHttpCharset() ? "; charset=" + r.getHttpCharset() : "");
            m.set(WARC.WARC_RECORD_CONTENT_TYPE, type);
            m.set(TikaCoreProperties.CONTENT_TYPE_HINT, type);
        }
        if (r.hasRecordId()) {
            m.set(WARC.WARC_RECORD_ID, r.getRecordId());
            // the record id names the child: it is unique, URLs are not. The path keeps the uuid
            m.set(TikaCoreProperties.RESOURCE_NAME_KEY, r.getRecordId().replaceAll("^<|>$", ""));
        }
        if (r.hasRecordDate()) {
            m.set(RECORD_DATE, Date.from(Instant.ofEpochSecond(r.getRecordDate().getSeconds(),
                    r.getRecordDate().getNanos())));
        }
        m.set(RECORD_TYPE, r.getRecordType().name()
                .substring("WARC_RECORD_TYPE_".length()).toLowerCase(Locale.ROOT));
        m.set(STREAM_POS, r.getStreamPos());
        m.set(PAYLOAD_LENGTH, record.length);
        if (record.truncated) {
            m.set(PAYLOAD_TRUNCATED, true);
        }
        m.set(HttpHeaders.CONTENT_LENGTH, Integer.toString(record.payload.size()));

        Metadata archive = out.metadata();
        Integer count = archive.getInt(RECORDS);
        archive.set(RECORDS, count == null ? 1 : count + 1);
        out.embedded(m, record.payload.newInput());
    }
    // end::emit[]

    private static void http(HeaderBlock headers, Metadata m) {
        if (headers.hasStatusLine()) {
            // "HTTP/1.1 200 OK"
            String[] parts = headers.getStatusLine().toStringUtf8().trim().split(" ", 3);
            if (parts.length >= 2) {
                m.set(Property.externalText(WARCParser.WARC_HTTP_STATUS), parts[1]);
            }
            if (parts.length == 3 && !parts[2].isBlank()) {
                m.set(Property.externalText(WARCParser.WARC_HTTP_STATUS_REASON), parts[2]);
            }
        }
        for (HeaderField field : headers.getFieldsList()) {
            m.add(WARCParser.WARC_HTTP_HEADER, name(field), field.getValue().toStringUtf8());
        }
    }

    private static String name(HeaderField field) {
        return new String(field.getName().toByteArray(), StandardCharsets.ISO_8859_1);
    }

    /** The record being received: its metadata, then its payload, a chunk at a time. */
    private static final class Record {
        private final int maxPayloadBytes;
        private RecordMetadata metadata;
        private ByteString payload = ByteString.EMPTY;
        private long length;
        private boolean truncated;
        private boolean aborted;

        Record(int maxPayloadBytes) {
            this.maxPayloadBytes = maxPayloadBytes;
        }

        void start(RecordMetadata metadata) {
            this.metadata = metadata;
            payload = ByteString.EMPTY;
            length = 0;
            truncated = false;
            aborted = false;
        }

        // tag::append[]
        void append(ByteString data) {
            length += data.size();
            int room = maxPayloadBytes - payload.size();
            if (data.size() > room) {
                truncated = true;
                data = data.substring(0, Math.max(room, 0));
            }
            // ByteString.concat builds a rope; no copy
            payload = payload.concat(data);
        }
        // end::append[]
    }
}
