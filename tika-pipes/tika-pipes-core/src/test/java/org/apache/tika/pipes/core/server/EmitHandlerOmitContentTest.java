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
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.List;
import java.util.Set;

import org.junit.jupiter.api.Test;

import org.apache.tika.metadata.Metadata;
import org.apache.tika.metadata.TikaCoreProperties;
import org.apache.tika.metadata.filter.IncludeFieldMetadataFilter;
import org.apache.tika.metadata.filter.MetadataFilter;
import org.apache.tika.metadata.filter.NoOpFilter;
import org.apache.tika.parser.ParseContext;
import org.apache.tika.parser.ParseRecord;
import org.apache.tika.parser.inference.InferenceDispatcher;
import org.apache.tika.pipes.api.FetchEmitTuple;
import org.apache.tika.pipes.api.ParseMode;
import org.apache.tika.pipes.api.PipesResult;
import org.apache.tika.pipes.api.emitter.EmitKey;
import org.apache.tika.pipes.api.fetcher.FetchKey;
import org.apache.tika.pipes.core.ContentBytesConfig;
import org.apache.tika.pipes.core.EmitStrategy;
import org.apache.tika.pipes.core.EmitStrategyConfig;
import org.apache.tika.pipes.core.OmitContentConfig;
import org.apache.tika.pipes.core.emitter.EmitDataImpl;

/** {@code omit-content-config} removes the extracted text from a PASSBACK_ALL result only. */
public class EmitHandlerOmitContentTest {

    private static final String TITLE = "dc:title";
    private static final MetadataFilter FILTER = new IncludeFieldMetadataFilter(Set.of(TITLE));

    @Test
    public void passbackAllOmitsContentFromEveryEntry() {
        ParseContext parseContext = context(EmitStrategy.PASSBACK_ALL);
        parseContext.set(OmitContentConfig.class, new OmitContentConfig());

        PipesResult result = passBack(parseContext);

        assertEquals(PipesResult.RESULT_STATUS.PARSE_SUCCESS, result.status());
        List<Metadata> passedBack = result.emitData().getMetadataList();
        assertEquals(2, passedBack.size());
        assertNull(passedBack.get(0).get(TikaCoreProperties.TIKA_CONTENT));
        assertNull(passedBack.get(1).get(TikaCoreProperties.TIKA_CONTENT));
        assertEquals("container", passedBack.get(0).get(TITLE));
        assertEquals("attachment", passedBack.get(1).get(TITLE));
    }

    @Test
    public void omittedContentIsNotMovedToContentBytes() {
        ParseContext parseContext = context(EmitStrategy.PASSBACK_ALL);
        parseContext.set(OmitContentConfig.class, new OmitContentConfig());
        parseContext.set(ParseMode.class, ParseMode.CONTENT_ONLY);
        parseContext.set(ContentBytesConfig.class, new ContentBytesConfig());

        EmitDataImpl passedBack = (EmitDataImpl) passBack(parseContext).emitData();

        assertNull(passedBack.getContentBytes());
        assertNull(passedBack.getMetadataList().get(0).get(TikaCoreProperties.TIKA_CONTENT));
    }

    @Test
    public void dynamicStrategyKeepsContent() {
        ParseContext parseContext = context(EmitStrategy.DYNAMIC);
        parseContext.set(OmitContentConfig.class, new OmitContentConfig());

        assertContentKept(passBack(parseContext));
    }

    @Test
    public void disabledConfigKeepsContent() {
        ParseContext parseContext = context(EmitStrategy.PASSBACK_ALL);
        OmitContentConfig disabled = new OmitContentConfig();
        disabled.setEnabled(false);
        parseContext.set(OmitContentConfig.class, disabled);

        assertContentKept(passBack(parseContext));
    }

    @Test
    public void passbackAllKeepsContentWithoutTheConfig() {
        assertContentKept(passBack(context(EmitStrategy.PASSBACK_ALL)));
    }

    @Test
    public void contentNobodyReadsIsUnused() {
        ParseContext parseContext = context(EmitStrategy.PASSBACK_ALL);
        parseContext.set(OmitContentConfig.class, new OmitContentConfig());

        assertTrue(contentUnused(NoOpFilter.NOOP_FILTER, null, parseContext));
        assertFalse(contentUnused(FILTER, null, parseContext), "the configured filter");
        assertFalse(contentUnused(NoOpFilter.NOOP_FILTER, new InferenceDispatcher(List.of()),
                parseContext), "text inference");

        parseContext.set(MetadataFilter.class, FILTER);
        assertFalse(contentUnused(NoOpFilter.NOOP_FILTER, null, parseContext),
                "the request's filter");
        parseContext.set(MetadataFilter.class, new NoOpFilter());
        assertTrue(contentUnused(FILTER, null, parseContext),
                "the request's filter replaces the configured one");
    }

    @Test
    public void contentIsUsedWhereTheOptionDoesNotApply() {
        ParseContext dynamic = context(EmitStrategy.DYNAMIC);
        dynamic.set(OmitContentConfig.class, new OmitContentConfig());

        assertFalse(contentUnused(NoOpFilter.NOOP_FILTER, null, dynamic));
        assertFalse(contentUnused(NoOpFilter.NOOP_FILTER, null,
                context(EmitStrategy.PASSBACK_ALL)));
    }

    private static boolean contentUnused(MetadataFilter configuredFilter,
                                         InferenceDispatcher inference,
                                         ParseContext parseContext) {
        return new EmitHandler(configuredFilter, inference, EmitStrategy.EMIT_ALL, null, null,
                EmitStrategyConfig.DEFAULT_DIRECT_EMIT_THRESHOLD_BYTES)
                .isContentUnused(parseContext);
    }

    private static void assertContentKept(PipesResult result) {
        assertEquals(PipesResult.RESULT_STATUS.PARSE_SUCCESS, result.status());
        List<Metadata> passedBack = result.emitData().getMetadataList();
        assertEquals("container text", passedBack.get(0).get(TikaCoreProperties.TIKA_CONTENT));
        assertEquals("attachment text", passedBack.get(1).get(TikaCoreProperties.TIKA_CONTENT));
    }

    /**
     * The handler is configured with EMIT_ALL, so the strategy that applies is the request's.
     * The two entries are far under the DYNAMIC threshold.
     */
    private static PipesResult passBack(ParseContext parseContext) {
        List<Metadata> metadataList = new ArrayList<>();
        metadataList.add(entry("container"));
        metadataList.add(entry("attachment"));
        EmitHandler emitHandler = new EmitHandler(null, null, EmitStrategy.EMIT_ALL, null, null,
                EmitStrategyConfig.DEFAULT_DIRECT_EMIT_THRESHOLD_BYTES);
        FetchEmitTuple tuple =
                new FetchEmitTuple("id", new FetchKey("fetcher", "key"), new EmitKey());
        return emitHandler.emitParseData(tuple,
                new MetadataListAndEmbeddedBytes(metadataList, null),
                new EmitHandler.Prepared("", true), parseContext);
    }

    private static ParseContext context(EmitStrategy requestStrategy) {
        ParseContext parseContext = new ParseContext();
        parseContext.set(EmitStrategyConfig.class, new EmitStrategyConfig(requestStrategy));
        parseContext.set(ParseRecord.class, new ParseRecord());
        return parseContext;
    }

    private static Metadata entry(String title) {
        Metadata metadata = new Metadata();
        metadata.set(TITLE, title);
        metadata.set(TikaCoreProperties.TIKA_CONTENT, title + " text");
        return metadata;
    }
}
