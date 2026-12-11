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
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;
import java.util.Random;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import org.apache.tika.grpc.v2.Document;
import org.apache.tika.grpc.v2.MetadataField;
import org.apache.tika.grpc.v2.MetadataValue;
import org.apache.tika.metadata.Geographic;
import org.apache.tika.metadata.HttpHeaders;
import org.apache.tika.metadata.Metadata;
import org.apache.tika.metadata.PDF;
import org.apache.tika.metadata.PagedText;
import org.apache.tika.metadata.Property;
import org.apache.tika.metadata.TIFF;
import org.apache.tika.metadata.TikaCoreProperties;
import org.apache.tika.metadata.XMP;

/**
 * Checks {@link DocumentInvariants} on real parses and on seeded random metadata. A failing
 * random case prints its seed; rerun it with {@code -Dtika.grpc.invariants.seed=<seed>}.
 */
class DocumentBuilderInvariantsTest extends ParseFixtureSupport {

    private static final int RANDOM_CASES = 2000;

    @ParameterizedTest
    @ValueSource(strings = {
            "testPDF.pdf",
            "testPDFTripleLangTitle.pdf",
            "testPDF_twoAuthors.pdf",
            "testPDF-custommetadata.pdf",
            "testPDF_XMPBasicSchema.pdf",
            "testPDF_diffTitles.pdf",
            "testPDF_PDFEncodedStringInXMP.pdf",
            "testPDF_incrementalUpdates.pdf",
            "testPDF_acroform3.pdf",
            "testPDF_Version.11.x.PDFA-1b.pdf",
            "testPDFVarious.pdf",
            "testJournalParser.pdf",
            "testPDFEmbeddingAndEmbedded.docx",
    })
    void realParsesKeepEveryKey(String fixture) throws Exception {
        Metadata metadata = parseFixture(fixture);
        DocumentInvariants.assertFaithful(metadata, map(metadata, fixture));
    }

    /** A title in three languages is the common multi-valued case: none may be dropped. */
    @Test
    void everyTitleOfAMultilingualPdfSurvives() throws Exception {
        Metadata metadata = parseFixture("testPDFTripleLangTitle.pdf");
        List<String> titles = DocumentInvariants.nonBlank(
                metadata.getValues(TikaCoreProperties.TITLE));
        Document document = map(metadata, "triple");
        if (titles.size() > 1) {
            MetadataValue extra = extra(document, TikaCoreProperties.TITLE.getName());
            assertEquals(titles, extra.getStrings().getValuesList());
        }
        assertEquals(titles.get(0), document.getMetadata().getTitle());
    }

    @Test
    void randomMetadataKeepsTheContract() {
        long seed = Long.getLong("tika.grpc.invariants.seed", System.nanoTime());
        Random random = new Random(seed);
        for (int i = 0; i < RANDOM_CASES; i++) {
            Metadata metadata = randomMetadata(random);
            try {
                Document document = DocumentBuilder.build(metadata, "case-" + i,
                        "PARSE_SUCCESS", 1L);
                DocumentInvariants.assertFaithful(metadata, document);
            } catch (AssertionError | RuntimeException e) {
                throw new AssertionError("case " + i + " of seed " + seed + " failed for "
                        + metadata, e);
            }
        }
    }

    /** Keys whose type Tika declares, one per value type, plus the typed Dublin Core keys. */
    private static final Property[] DECLARED = {
            TikaCoreProperties.TITLE,
            TikaCoreProperties.DESCRIPTION,
            TikaCoreProperties.RIGHTS,
            TikaCoreProperties.CREATED,
            TikaCoreProperties.MODIFIED,
            TikaCoreProperties.CREATOR,
            TikaCoreProperties.SUBJECT,
            TikaCoreProperties.LANGUAGE,
            TikaCoreProperties.PUBLISHER,
            TikaCoreProperties.IDENTIFIER,
            PagedText.N_PAGES,
            PDF.CHARACTERS_PER_PAGE,
            Geographic.LATITUDE,
            TIFF.EXPOSURE_TIME,
            PDF.IS_ENCRYPTED,
            XMP.CREATE_DATE,
    };

    /** Keys Tika declares no type for: values that look typed must stay strings. */
    private static final String[] UNDECLARED = {
            "custom:looks-like-int", "custom:looks-like-date", "custom:looks-like-bool",
            "X-Custom-Header", "unprefixed",
    };

    private static final String[] INTEGERS = {"0", "42", "-7", " 9 ", "9223372036854775807"};
    private static final String[] NOT_INTEGERS = {"4.2", "abc", "9223372036854775808", "0x10"};
    private static final String[] REALS = {"0.5", "-12.25", "1e3", "7", "NaN"};
    private static final String[] NOT_REALS = {"abc", "1,5", "--1"};
    private static final String[] BOOLEANS = {"true", "FALSE", "Yes", "no", "1", "0"};
    private static final String[] NOT_BOOLEANS = {"maybe", "on", "2"};
    private static final String[] DATES = {
            "2024-01-02T03:04:05Z", "2024-01-02T03:04:05", "1999-12-31T23:59:59-05:00",
            "2020-02-29T00:00:00.123Z"};
    private static final String[] NOT_DATES = {"2024", "2024-01", "yesterday", "13/13/2013"};
    private static final String[] BLANKS = {"", " ", "\t"};
    private static final String[] TEXT = {
            "Title", "  padded  ", "Ünïcödé", "日本語のタイトル", "a,b;c", "line\nbreak"};

    private static Metadata randomMetadata(Random random) {
        Metadata metadata = new Metadata();
        if (random.nextBoolean()) {
            metadata.set(HttpHeaders.CONTENT_TYPE, pick(random, "text/plain", "application/pdf",
                    " text/html; charset=UTF-8 "));
        }
        if (random.nextInt(4) == 0) {
            metadata.set(HttpHeaders.CONTENT_LENGTH, pick(random, "0", "1234", "-1", "big"));
        }
        if (random.nextInt(4) == 0) {
            metadata.set(TikaCoreProperties.RESOURCE_NAME_KEY, pick(random, "a.pdf", " b.txt "));
        }
        if (random.nextInt(3) == 0) {
            metadata.add(TikaCoreProperties.TIKA_PARSED_BY, "org.apache.tika.parser.DefaultParser");
            metadata.add(TikaCoreProperties.TIKA_PARSED_BY, "org.example.LeafParser");
        }
        if (random.nextInt(5) == 0) {
            metadata.set(TikaCoreProperties.TIKA_CONTENT, "the extracted text");
        }
        int keys = random.nextInt(8);
        for (int k = 0; k < keys; k++) {
            if (random.nextInt(3) == 0) {
                String key = UNDECLARED[random.nextInt(UNDECLARED.length)];
                addValues(metadata, key, random, pickPool(random, INTEGERS, DATES, BOOLEANS, TEXT));
            } else {
                Property property = DECLARED[random.nextInt(DECLARED.length)];
                addValues(metadata, property.getName(), random, valuesFor(property, random));
            }
        }
        return metadata;
    }

    private static void addValues(Metadata metadata, String key, Random random, String[] pool) {
        int count = 1 + random.nextInt(3);
        for (int i = 0; i < count; i++) {
            String value = random.nextInt(8) == 0 ? pick(random, BLANKS) : pick(random, pool);
            metadata.add(key, value);
        }
    }

    /** Mostly values of the declared type, sometimes one that is not, to force a fallback. */
    private static String[] valuesFor(Property property, Random random) {
        boolean valid = random.nextInt(4) != 0;
        return switch (property.getPrimaryProperty().getValueType()) {
            case INTEGER -> valid ? INTEGERS : NOT_INTEGERS;
            case REAL, RATIONAL -> valid ? REALS : NOT_REALS;
            case BOOLEAN -> valid ? BOOLEANS : NOT_BOOLEANS;
            case DATE -> valid ? DATES : NOT_DATES;
            default -> TEXT;
        };
    }

    private static String[] pickPool(Random random, String[]... pools) {
        return pools[random.nextInt(pools.length)];
    }

    private static String pick(Random random, String... values) {
        return values[random.nextInt(values.length)];
    }

    private static MetadataValue extra(Document document, String key) {
        for (MetadataField field : document.getExtraList()) {
            if (field.getKey().equals(key)) {
                return field.getValue();
            }
        }
        assertTrue(false, key + " not in extra");
        return null;
    }
}
