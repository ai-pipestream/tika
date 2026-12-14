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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import java.io.IOException;
import java.io.InputStream;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;

import org.junit.jupiter.api.Test;

import org.apache.tika.io.TikaInputStream;
import org.apache.tika.metadata.HttpHeaders;
import org.apache.tika.metadata.Metadata;
import org.apache.tika.metadata.TikaCoreProperties;
import org.apache.tika.mime.MediaTypeRegistry;
import org.apache.tika.parser.AutoDetectParser;
import org.apache.tika.parser.DefaultParser;
import org.apache.tika.parser.ParseContext;
import org.apache.tika.parser.Parser;
import org.apache.tika.parser.RecursiveParserWrapper;
import org.apache.tika.parser.warc.WARCParser;
import org.apache.tika.sax.BasicContentHandlerFactory;
import org.apache.tika.sax.RecursiveParserWrapperHandler;

/**
 * Runs against a real fastwarc-grpc at {@code FASTWARC_GRPC_TARGET} (default
 * {@code localhost:50060}), and is skipped when none is listening.
 */
public class FastWarcParserLiveTest {

    private static final String URI = WARCParser.WARC_HEADER.key("WARC-Target-URI");

    @Test
    void replacesTikasWarcParserAndFindsTheSamePages() throws Exception {
        assumeServer();
        for (String file : List.of("testWARC_multiple.warc.gz", "cc.warc.gz")) {
            List<Metadata> fast = parse(new AutoDetectParser(), file);
            List<Metadata> tika = parse(withoutFastWarc(), file);

            Metadata archive = fast.get(0);
            assertTrue(Arrays.asList(archive.getValues(TikaCoreProperties.TIKA_PARSED_BY))
                    .contains(FastWarcParser.class.getName()), file);
            assertFalse(Arrays.asList(tika.get(0).getValues(TikaCoreProperties.TIKA_PARSED_BY))
                    .contains(FastWarcParser.class.getName()), file);

            List<Metadata> fastPages = responses(fast);
            List<Metadata> tikaPages = pages(tika);
            assertEquals(tikaPages.size(), fastPages.size(), file);
            assertEquals(fast.size() - 1, archive.getInt(FastWarcParser.RECORDS), file);
            for (int i = 0; i < tikaPages.size(); i++) {
                Metadata f = fastPages.get(i);
                Metadata t = tikaPages.get(i);
                String where = file + " " + f.get(URI);
                assertEquals(t.get(URI), f.get(URI), where);
                assertEquals(t.get(HttpHeaders.CONTENT_TYPE), f.get(HttpHeaders.CONTENT_TYPE),
                        where);
                assertEquals(text(t), text(f), where);
                assertEquals(t.get(WARCParser.WARC_HTTP_STATUS),
                        f.get(WARCParser.WARC_HTTP_STATUS), where);
                assertTrue(f.getInt(FastWarcParser.STREAM_POS) >= 0, where);
                assertTrue(f.get(FastWarcParser.RECORD_DATE) != null, where);
                assertNull(f.get(FastWarcParser.PAYLOAD_TRUNCATED), where);
            }
        }
    }

    @Test
    void aLargeArchiveComesBackWholeAndInOrder() throws Exception {
        assumeServer();
        int records = 2000;
        byte[] warc = generatedWarc(records);
        List<Metadata> fast = parse(new AutoDetectParser(), warc, "generated.warc");
        List<Metadata> tika = parse(withoutFastWarc(), warc, "generated.warc");

        assertEquals(records + 1, fast.size());
        assertEquals(tika.size(), fast.size());
        assertEquals(records, fast.get(0).getInt(FastWarcParser.RECORDS));
        for (int i = 1; i <= records; i++) {
            Metadata f = fast.get(i);
            Metadata t = tika.get(i);
            assertEquals("http://example.com/page/" + (i - 1), f.get(URI));
            assertEquals(t.get(URI), f.get(URI));
            assertEquals(t.get(TikaCoreProperties.TITLE), f.get(TikaCoreProperties.TITLE));
            assertEquals(text(t), text(f));
        }
    }

    /** A plain WARC of {@code records} response records, each an HTML page. */
    static byte[] generatedWarc(int records) {
        StringBuilder warc = new StringBuilder();
        for (int i = 0; i < records; i++) {
            String body = "<html><head><title>Page " + i + "</title></head><body>"
                    + ("<p>Record " + i + " of a generated crawl.</p>").repeat(20)
                    + "</body></html>";
            String http = "HTTP/1.1 200 OK\r\n"
                    + "Content-Type: text/html; charset=UTF-8\r\n"
                    + "Content-Length: " + body.length() + "\r\n\r\n" + body;
            warc.append("WARC/1.0\r\n")
                    .append("WARC-Type: response\r\n")
                    .append("WARC-Record-ID: <urn:uuid:").append(new UUID(0, i)).append(">\r\n")
                    .append("WARC-Date: 2026-01-01T00:00:00Z\r\n")
                    .append("WARC-Target-URI: http://example.com/page/").append(i).append("\r\n")
                    .append("Content-Type: application/http; msgtype=response\r\n")
                    .append("Content-Length: ").append(http.length()).append("\r\n\r\n")
                    .append(http).append("\r\n\r\n");
        }
        return warc.toString().getBytes(StandardCharsets.US_ASCII);
    }

    /**
     * Tika's pages, one per response record. Tika's WARCParser passes a page stored with
     * Content-Encoding: gzip on as gzip, and the page is its child; fastwarc-grpc decodes it,
     * so compare with the child, keeping the record's own keys.
     */
    private static List<Metadata> pages(List<Metadata> docs) {
        List<Metadata> pages = new ArrayList<>();
        for (int i = 1; i < docs.size(); i++) {
            Metadata record = docs.get(i);
            if (record.get(URI) == null) {
                continue;
            }
            if ("application/gzip".equals(record.get(HttpHeaders.CONTENT_TYPE))) {
                Metadata page = docs.get(i - 1);
                record.set(HttpHeaders.CONTENT_TYPE, page.get(HttpHeaders.CONTENT_TYPE));
                record.set(TikaCoreProperties.TIKA_CONTENT, page.get(TikaCoreProperties.TIKA_CONTENT));
            }
            pages.add(record);
        }
        return pages;
    }

    private static String text(Metadata m) {
        return Objects.toString(m.get(TikaCoreProperties.TIKA_CONTENT), "").trim();
    }

    private static List<Metadata> responses(List<Metadata> docs) {
        List<Metadata> pages = new ArrayList<>();
        for (Metadata m : docs.subList(1, docs.size())) {
            if ("response".equals(m.get(FastWarcParser.RECORD_TYPE))) {
                pages.add(m);
            }
        }
        return pages;
    }

    static Parser withoutFastWarc() {
        return new AutoDetectParser(new DefaultParser(MediaTypeRegistry.getDefaultRegistry(),
                new org.apache.tika.config.ServiceLoader(), Set.of(FastWarcParser.class)));
    }

    static List<Metadata> parse(Parser parser, String resource) throws Exception {
        try (InputStream in = FastWarcParserLiveTest.class.getResourceAsStream("/" + resource)) {
            return parse(parser, in.readAllBytes(), resource);
        }
    }

    static List<Metadata> parse(Parser parser, byte[] content, String name) throws Exception {
        RecursiveParserWrapper wrapper = new RecursiveParserWrapper(parser);
        RecursiveParserWrapperHandler handler = new RecursiveParserWrapperHandler(
                new BasicContentHandlerFactory(BasicContentHandlerFactory.HANDLER_TYPE.TEXT, -1));
        Metadata metadata = new Metadata();
        metadata.set(TikaCoreProperties.RESOURCE_NAME_KEY, name);
        try (TikaInputStream tis = TikaInputStream.get(content)) {
            wrapper.parse(tis, handler, metadata, new ParseContext());
        }
        return handler.getMetadataList();
    }

    private static void assumeServer() {
        String target = new FastWarcParser().target();
        int colon = target.lastIndexOf(':');
        boolean up;
        try (Socket socket = new Socket()) {
            socket.connect(new InetSocketAddress(target.substring(0, colon),
                    Integer.parseInt(target.substring(colon + 1))), 1000);
            up = true;
        } catch (IOException | RuntimeException e) {
            up = false;
        }
        assumeTrue(up, "no fastwarc-grpc at " + target);
    }
}
