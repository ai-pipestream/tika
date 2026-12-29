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
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import org.apache.tika.parser.ParseContext;
import org.apache.tika.pipes.api.ParseMode;
import org.apache.tika.sax.BasicContentHandlerFactory;
import org.apache.tika.sax.BasicContentHandlerFactory.HANDLER_TYPE;
import org.apache.tika.sax.ContentHandlerFactory;

/** What {@link ParseHandler#ignoreContent} keeps of the configured content handler. */
public class ParseHandlerIgnoreContentTest {

    @Test
    public void everythingButTheTypeStaysAsConfigured() {
        BasicContentHandlerFactory configured =
                new BasicContentHandlerFactory(HANDLER_TYPE.MARKDOWN, 100);
        configured.setThrowOnWriteLimitReached(false);
        configured.setValidateXHTML(true);

        BasicContentHandlerFactory used =
                (BasicContentHandlerFactory) ignoreContent(configured, ParseMode.RMETA);

        assertEquals(HANDLER_TYPE.IGNORE, used.getType());
        assertEquals(100, used.getWriteLimit());
        assertFalse(used.isThrowOnWriteLimitReached());
        assertTrue(used.isValidateXHTML());
        assertEquals(HANDLER_TYPE.MARKDOWN, configured.getType(),
                "the configured factory serves other requests too");
    }

    @ParameterizedTest
    @EnumSource(value = ParseMode.class, names = "RMETA", mode = EnumSource.Mode.EXCLUDE)
    public void otherParseModesKeepTheirHandler(ParseMode parseMode) {
        ContentHandlerFactory configured =
                new BasicContentHandlerFactory(HANDLER_TYPE.TEXT, 100);

        assertSame(configured, ignoreContent(configured, parseMode));
    }

    @Test
    public void aFactoryOfAnotherClassIsKept() {
        ContentHandlerFactory configured =
                new BasicContentHandlerFactory(HANDLER_TYPE.TEXT, 100)::createHandler;

        assertSame(configured, ignoreContent(configured, ParseMode.RMETA));
    }

    /** The factory a parse uses after {@code ignoreContent}, {@code configured} being the default. */
    private static ContentHandlerFactory ignoreContent(ContentHandlerFactory configured,
                                                       ParseMode parseMode) {
        ParseContext parseContext = new ParseContext();
        ParseHandler parseHandler =
                new ParseHandler(null, null, null, null, null, configured, parseMode);
        parseHandler.ignoreContent(parseContext);
        return parseContext.get(ContentHandlerFactory.class, configured);
    }
}
