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
package org.apache.tika.grpc.examples;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;

import com.google.protobuf.Timestamp;

import org.apache.tika.grpc.v2.Document;
import org.apache.tika.grpc.v2.DocumentMetadata;
import org.apache.tika.grpc.v2.EmbeddedDocument;
import org.apache.tika.grpc.v2.ExtensionResult;
import org.apache.tika.grpc.v2.MetadataField;
import org.apache.tika.grpc.v2.MetadataValue;
import org.apache.tika.grpc.v2.ParseStatus;

/**
 * Reading a {@link Document} the way the contract intends: the common Dublin Core fields
 * from {@code metadata}, everything else from {@code extra} by key, with its declared type.
 * Copy what you need; nothing here is required to use the service.
 */
public final class Documents {

    private Documents() {
    }

    /** The value Tika recorded for {@code key} in {@code extra}, if any. */
    public static Optional<MetadataValue> extra(Document document, String key) {
        for (MetadataField field : document.getExtraList()) {
            if (field.getKey().equals(key)) {
                return Optional.of(field.getValue());
            }
        }
        return Optional.empty();
    }

    /** The first value of an integer key, such as {@code xmpTPg:NPages}. */
    public static Optional<Long> integer(Document document, String key) {
        return extra(document, key)
                .filter(v -> v.hasIntegers() && v.getIntegers().getValuesCount() > 0)
                .map(v -> v.getIntegers().getValues(0));
    }

    /** The first value of a date key, such as {@code dcterms:created} on an embedded part. */
    public static Optional<Instant> timestamp(Document document, String key) {
        return extra(document, key)
                .filter(v -> v.hasTimestamps() && v.getTimestamps().getValuesCount() > 0)
                .map(v -> toInstant(v.getTimestamps().getValues(0)));
    }

    /**
     * Every value of {@code key} as text, whatever its type, the way v1's fields map would
     * show the first of them. Use it for logging or a key you do not know the type of.
     */
    public static List<String> asStrings(Document document, String key) {
        return extra(document, key).map(Documents::asStrings).orElse(List.of());
    }

    static List<String> asStrings(MetadataValue value) {
        List<String> out = new ArrayList<>();
        switch (value.getValuesCase()) {
            case STRINGS -> out.addAll(value.getStrings().getValuesList());
            case INTEGERS -> value.getIntegers().getValuesList().forEach(v -> out.add(v.toString()));
            case NUMBERS -> value.getNumbers().getValuesList().forEach(v -> out.add(v.toString()));
            case BOOLEANS -> value.getBooleans().getValuesList().forEach(v -> out.add(v.toString()));
            case TIMESTAMPS -> value.getTimestamps().getValuesList()
                    .forEach(v -> out.add(toInstant(v).toString()));
            default -> {
            }
        }
        return out;
    }

    /** The type of an {@code extra} entry, for display: strings, integers, timestamps... */
    static String typeOf(MetadataValue value) {
        return value.getValuesCase().name().toLowerCase(java.util.Locale.ROOT);
    }

    public static Instant toInstant(Timestamp timestamp) {
        return Instant.ofEpochSecond(timestamp.getSeconds(), timestamp.getNanos());
    }

    /** True when the Document can be used: parsed, perhaps with something lost on the way. */
    public static boolean usable(Document document) {
        ParseStatus.Status status = document.getStatus().getStatus();
        return status == ParseStatus.Status.STATUS_SUCCESS
                || status == ParseStatus.Status.STATUS_PARTIAL;
    }

    /** The result slot of an external parser, present when it was called for this Document. */
    public static Optional<ExtensionResult> extension(Document document, String producerId) {
        for (ExtensionResult result : document.getExtensionsList()) {
            if (result.getProducerId().equals(producerId)) {
                return Optional.of(result);
            }
        }
        return Optional.empty();
    }

    /** The child documents {@code producerId} added, in its order. */
    public static List<EmbeddedDocument> embedded(Document document, String producerId) {
        List<EmbeddedDocument> children = new ArrayList<>();
        for (EmbeddedDocument child : document.getEmbeddedList()) {
            if (child.getProducerId().equals(producerId)) {
                children.add(child);
            }
        }
        return children;
    }

    /**
     * True when {@code producerId}'s children are the whole list: it was called, read to the
     * end, and no limit cut what it returned. Check this before treating a record that is not
     * in the list as one the container does not have.
     */
    public static boolean childrenComplete(Document document, String producerId) {
        return extension(document, producerId)
                .filter(r -> r.getStatus() == ExtensionResult.Status.STATUS_OK
                        || r.getStatus() == ExtensionResult.Status.STATUS_EMPTY)
                .filter(r -> !r.getTruncated())
                .isPresent();
    }

    /** A few lines that show what a Document holds. */
    public static String describe(Document document) {
        StringBuilder sb = new StringBuilder();
        ParseStatus status = document.getStatus();
        sb.append("id:           ").append(document.getId()).append('\n');
        sb.append("status:       ").append(status.getStatus())
                .append(" (pipes ").append(status.getPipesStatus()).append(")\n");
        for (String error : status.getErrorsList()) {
            sb.append("error:        ").append(error).append('\n');
        }
        sb.append("content type: ").append(document.getContentType()).append('\n');
        if (!document.getOrigin().getParser().isEmpty()) {
            sb.append("parser:       ").append(document.getOrigin().getParser()).append('\n');
        }
        DocumentMetadata meta = document.getMetadata();
        if (!meta.getTitle().isEmpty()) {
            sb.append("title:        ").append(meta.getTitle()).append('\n');
        }
        if (meta.getAuthorsCount() > 0) {
            sb.append("authors:      ").append(String.join(", ", meta.getAuthorsList()))
                    .append('\n');
        }
        if (meta.getKeywordsCount() > 0) {
            sb.append("keywords:     ").append(String.join(", ", meta.getKeywordsList()))
                    .append('\n');
        }
        if (meta.hasCreated()) {
            sb.append("created:      ").append(toInstant(meta.getCreated())).append('\n');
        }
        if (meta.hasModified()) {
            sb.append("modified:     ").append(toInstant(meta.getModified())).append('\n');
        }
        sb.append("extra:        ").append(document.getExtraCount()).append(" keys\n");
        for (MetadataField field : document.getExtraList()) {
            sb.append("  ").append(field.getKey()).append(" (").append(typeOf(field.getValue()))
                    .append(") = ").append(asStrings(field.getValue())).append('\n');
        }
        for (ExtensionResult result : document.getExtensionsList()) {
            sb.append("extension:    ").append(result.getProducerId()).append(' ')
                    .append(result.getStatus()).append(", kept ")
                    .append(result.getEmbeddedKept()).append(" of ")
                    .append(result.getEmbeddedReported()).append(" children")
                    .append(result.getTruncated() ? " (truncated)" : "").append('\n');
            for (String warning : result.getWarningsList()) {
                sb.append("  warning: ").append(warning).append('\n');
            }
        }
        for (EmbeddedDocument child : document.getEmbeddedList()) {
            sb.append("embedded:     ").append(child.getProducerId()).append(' ')
                    .append(child.getPath());
            if (!child.getMetadata().getTitle().isEmpty()) {
                sb.append(" \"").append(child.getMetadata().getTitle()).append('"');
            }
            sb.append('\n');
        }
        return sb.toString();
    }
}
