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
package org.apache.tika.grpc.mapper;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.function.Function;

import com.google.protobuf.Timestamp;

import org.apache.tika.digest.DigestDef;
import org.apache.tika.grpc.v2.Document;
import org.apache.tika.grpc.v2.DocumentMetadata;
import org.apache.tika.grpc.v2.MetadataField;
import org.apache.tika.grpc.v2.MetadataValue;
import org.apache.tika.metadata.HttpHeaders;
import org.apache.tika.metadata.Metadata;
import org.apache.tika.metadata.Property;
import org.apache.tika.metadata.TikaCoreProperties;
import org.apache.tika.serialization.MetadataValueTypes;
import org.apache.tika.utils.TikaDates;

/**
 * The promises the Document contract makes about Tika's metadata, checked against the
 * {@link Metadata} a Document was built from, with an oracle that does not call the mapper:
 * <ul>
 *   <li>no key is lost: a key with a non-blank value is in {@code extra} or has a typed
 *   home (envelope, origin, status or a Dublin Core field), and a single-valued typed
 *   field never hides a second value;</li>
 *   <li>no key is invented, and none appears twice in {@code extra};</li>
 *   <li>nothing is guessed: an {@code extra} entry is typed only when Tika declares the
 *   key's type, and is typed whenever every value parses as that type;</li>
 *   <li>values keep their order, count and meaning.</li>
 * </ul>
 */
final class DocumentInvariants {

    private static final String SHA256_KEY =
            new DigestDef(DigestDef.Algorithm.SHA256, DigestDef.Encoding.HEX).metadataKey();

    private static final Set<Property.ValueType> SCALAR_TYPES = Set.of(
            Property.ValueType.INTEGER, Property.ValueType.REAL, Property.ValueType.RATIONAL,
            Property.ValueType.BOOLEAN, Property.ValueType.DATE);

    private DocumentInvariants() {
    }

    static void assertFaithful(Metadata md, Document doc) {
        Map<String, MetadataValue> extra = new LinkedHashMap<>();
        for (MetadataField field : doc.getExtraList()) {
            assertNull(extra.put(field.getKey(), field.getValue()),
                    "key appears twice in extra: " + field.getKey());
        }
        for (String key : extra.keySet()) {
            assertTrue(md.getValues(key).length > 0,
                    "extra invents a key Tika never recorded: " + key);
        }
        for (String key : md.names()) {
            List<String> values = nonBlank(md.getValues(key));
            MetadataValue value = extra.get(key);
            if (value != null) {
                assertValueFaithful(key, values, value);
            } else if (!values.isEmpty()) {
                assertTypedHome(key, md, values, doc);
            }
        }
        assertTypedFieldsMatchFirstValue(md, doc);
    }

    /** A key not in {@code extra} must be one the Document carries somewhere else, whole. */
    private static void assertTypedHome(String key, Metadata md, List<String> values,
                                        Document doc) {
        DocumentMetadata meta = doc.getMetadata();
        if (key.equals(TikaCoreProperties.TIKA_CONTENT.getName())) {
            return; // the text is not part of the Document yet
        } else if (key.equals(HttpHeaders.CONTENT_TYPE.getName())) {
            assertEquals(values.get(0), doc.getContentType(), key);
        } else if (key.equals(TikaCoreProperties.RESOURCE_NAME_KEY.getName())) {
            assertEquals(values.get(0), doc.getOrigin().getFilename(), key);
        } else if (key.equals(HttpHeaders.CONTENT_LENGTH.getName())) {
            assertEquals(Long.parseLong(values.get(0)), doc.getOrigin().getByteSize(), key);
        } else if (key.equals(SHA256_KEY)) {
            assertEquals(values.get(0), doc.getOrigin().getSha256(), key);
        } else if (key.equals(TikaCoreProperties.TIKA_PARSED_BY.getName())) {
            assertEquals(values.get(values.size() - 1), doc.getOrigin().getParser(), key);
            if (nonBlank(md.getValues(TikaCoreProperties.TIKA_PARSED_BY_FULL_SET)).isEmpty()) {
                assertEquals(values, doc.getStatus().getParsersUsedList(), key);
            }
        } else if (key.equals(TikaCoreProperties.TIKA_PARSED_BY_FULL_SET.getName())) {
            assertEquals(values, doc.getStatus().getParsersUsedList(), key);
        } else if (key.equals(TikaCoreProperties.CREATOR.getName())) {
            assertEquals(values, meta.getAuthorsList(), key);
        } else if (key.equals(TikaCoreProperties.SUBJECT.getName())) {
            assertEquals(values, meta.getKeywordsList(), key);
        } else if (key.equals(TikaCoreProperties.LANGUAGE.getName())) {
            assertEquals(values, meta.getLanguagesList(), key);
        } else if (key.equals(TikaCoreProperties.PUBLISHER.getName())) {
            assertEquals(values, meta.getPublishersList(), key);
        } else if (key.equals(TikaCoreProperties.IDENTIFIER.getName())) {
            assertEquals(values, meta.getIdentifiersList(), key);
        } else if (isSingleValuedDublinCore(key)) {
            // consumed only when it held exactly one value, so a second one cannot hide
            assertEquals(1, md.getValues(key).length,
                    key + " has several values but is not in extra: " + values);
        } else {
            fail("key lost: " + key + "=" + values + " is neither in extra nor typed");
        }
    }

    private static boolean isSingleValuedDublinCore(String key) {
        return key.equals(TikaCoreProperties.TITLE.getName())
                || key.equals(TikaCoreProperties.DESCRIPTION.getName())
                || key.equals(TikaCoreProperties.RIGHTS.getName())
                || key.equals(TikaCoreProperties.CREATED.getName())
                || key.equals(TikaCoreProperties.MODIFIED.getName());
    }

    /** A single-valued typed field holds the key's first value, when that value is usable. */
    private static void assertTypedFieldsMatchFirstValue(Metadata md, Document doc) {
        DocumentMetadata meta = doc.getMetadata();
        assertFirst(md, TikaCoreProperties.TITLE, meta.getTitle());
        assertFirst(md, TikaCoreProperties.DESCRIPTION, meta.getDescription());
        assertFirst(md, TikaCoreProperties.RIGHTS, meta.getRights());
        assertFirstDate(md, TikaCoreProperties.CREATED, meta.hasCreated() ? meta.getCreated() : null);
        assertFirstDate(md, TikaCoreProperties.MODIFIED,
                meta.hasModified() ? meta.getModified() : null);
    }

    private static void assertFirst(Metadata md, Property key, String typed) {
        String first = md.get(key);
        String expected = first == null || first.trim().isEmpty() ? "" : first.trim();
        assertEquals(expected, typed, key.getName() + " typed field is not the first value");
    }

    private static void assertFirstDate(Metadata md, Property key, Timestamp typed) {
        String first = md.get(key);
        Instant expected = first == null ? null : parseDate(first.trim());
        assertEquals(expected == null ? null : timestamp(expected), typed,
                key.getName() + " typed field is not the first value");
    }

    private static void assertValueFaithful(String key, List<String> raw, MetadataValue value) {
        Property.ValueType declared = declaredType(key);
        switch (value.getValuesCase()) {
            case STRINGS:
                assertEquals(raw, value.getStrings().getValuesList(), key);
                if (declared != null && SCALAR_TYPES.contains(declared)) {
                    assertFalse(allParse(raw, declared), key + " is declared " + declared
                            + " and every value parses, but it arrived as strings: " + raw);
                }
                break;
            case INTEGERS:
                assertEquals(Property.ValueType.INTEGER, declared, key + " typed as integers");
                assertEquals(parseAll(raw, Long::parseLong), value.getIntegers().getValuesList(),
                        key);
                break;
            case NUMBERS:
                assertTrue(declared == Property.ValueType.REAL
                        || declared == Property.ValueType.RATIONAL, key + " typed as numbers");
                assertEquals(parseAll(raw, Double::parseDouble),
                        value.getNumbers().getValuesList(), key);
                break;
            case BOOLEANS:
                assertEquals(Property.ValueType.BOOLEAN, declared, key + " typed as booleans");
                assertEquals(parseAll(raw, DocumentInvariants::parseBoolean),
                        value.getBooleans().getValuesList(), key);
                break;
            case TIMESTAMPS:
                assertEquals(Property.ValueType.DATE, declared, key + " typed as timestamps");
                assertEquals(parseAll(raw, v -> timestamp(parseDate(v))),
                        value.getTimestamps().getValuesList(), key);
                break;
            default:
                fail(key + " has an empty value in extra");
        }
    }

    static Property.ValueType declaredType(String key) {
        Property property = Property.get(key);
        return property != null ? property.getPrimaryProperty().getValueType()
                : MetadataValueTypes.get(key);
    }

    private static boolean allParse(List<String> raw, Property.ValueType type) {
        for (String v : raw) {
            try {
                Object parsed = switch (type) {
                    case INTEGER -> Long.parseLong(v);
                    case REAL, RATIONAL -> Double.parseDouble(v);
                    case BOOLEAN -> parseBoolean(v);
                    case DATE -> parseDate(v);
                    default -> v;
                };
                if (parsed == null) {
                    return false;
                }
            } catch (NumberFormatException e) {
                return false;
            }
        }
        return true;
    }

    private static <T> List<T> parseAll(List<String> raw, Function<String, T> parse) {
        List<T> parsed = new ArrayList<>(raw.size());
        for (String v : raw) {
            T t = parse.apply(v);
            assertNotNull(t, "value did not parse: " + v);
            parsed.add(t);
        }
        return parsed;
    }

    /** The boolean tokens the contract documents: true/yes/1 and false/no/0, any case. */
    static Boolean parseBoolean(String v) {
        return switch (v.toLowerCase(Locale.ROOT)) {
            case "true", "yes", "1" -> Boolean.TRUE;
            case "false", "no", "0" -> Boolean.FALSE;
            default -> null;
        };
    }

    static Instant parseDate(String v) {
        return TikaDates.parse(v).filter(TikaDates.ParsedDate::isFullPrecision)
                .map(TikaDates.ParsedDate::toInstant).orElse(null);
    }

    static Timestamp timestamp(Instant instant) {
        return instant == null ? null : Timestamp.newBuilder()
                .setSeconds(instant.getEpochSecond()).setNanos(instant.getNano()).build();
    }

    static List<String> nonBlank(String[] values) {
        List<String> out = new ArrayList<>();
        if (values != null) {
            for (String v : values) {
                if (v != null && !v.trim().isEmpty()) {
                    out.add(v.trim());
                }
            }
        }
        return out;
    }
}
