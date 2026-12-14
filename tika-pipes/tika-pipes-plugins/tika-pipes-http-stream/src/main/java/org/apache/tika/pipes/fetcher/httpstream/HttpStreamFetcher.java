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
package org.apache.tika.pipes.fetcher.httpstream;

import java.io.IOException;
import java.io.InputStream;
import java.io.InterruptedIOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.Locale;

import org.apache.tika.exception.TikaConfigException;
import org.apache.tika.exception.TikaException;
import org.apache.tika.io.TemporaryResources;
import org.apache.tika.io.TikaInputStream;
import org.apache.tika.metadata.HttpHeaders;
import org.apache.tika.metadata.Metadata;
import org.apache.tika.metadata.Property;
import org.apache.tika.metadata.TikaCoreProperties;
import org.apache.tika.parser.ParseContext;
import org.apache.tika.pipes.api.fetcher.Fetcher;
import org.apache.tika.plugins.AbstractTikaExtension;
import org.apache.tika.plugins.ExtensionConfig;
import org.apache.tika.utils.StringUtils;

/**
 * Fetches a URL and hands the response body to the parser as it arrives. Nothing is
 * written to disk: a parser that reads the document once, front to back, never sees a temp
 * file. One that needs random access (zip-based Office files, PDF) still makes one, through
 * {@link TikaInputStream#getPath()}, as it would with any stream.
 * <p>
 * The connection stays open while the document is parsed and closes with the stream. The
 * fetch key is the URL; only http and https are fetched.
 * <p>
 * Records the same {@code http-header:} and {@code http-connection:} keys as the
 * {@code http-fetcher}.
 */
public class HttpStreamFetcher extends AbstractTikaExtension implements Fetcher {

    public static final Property HTTP_STATUS_CODE =
            Property.externalInteger("http-header:status-code");
    public static final Property HTTP_CONTENT_TYPE =
            Property.externalText("http-header:content-type");
    public static final Property HTTP_CONTENT_ENCODING =
            Property.externalText("http-header:content-encoding");
    public static final Property HTTP_NUM_REDIRECTS =
            Property.externalInteger("http-connection:num-redirects");
    public static final Property HTTP_TARGET_URL =
            Property.externalText("http-connection:target-url");

    private final HttpStreamFetcherConfig config;
    private final HttpClient client;

    public HttpStreamFetcher(ExtensionConfig extensionConfig) throws TikaConfigException {
        super(extensionConfig);
        this.config = HttpStreamFetcherConfig.load(extensionConfig.json());
        for (String header : config.getRequestHeaders()) {
            if (header.indexOf(':') < 1) {
                throw new TikaConfigException("requestHeaders entries are \"Name: value\", got: "
                        + header);
            }
        }
        this.client = HttpClient.newBuilder()
                .connectTimeout(Duration.ofMillis(config.getConnectTimeoutMillis()))
                .followRedirects(config.isFollowRedirects()
                        ? HttpClient.Redirect.NORMAL : HttpClient.Redirect.NEVER)
                .build();
    }

    @Override
    public TikaInputStream fetch(String fetchKey, Metadata metadata, ParseContext parseContext)
            throws IOException, TikaException {
        URI uri;
        try {
            uri = URI.create(fetchKey);
        } catch (IllegalArgumentException e) {
            throw new IOException("not a URL: " + fetchKey, e);
        }
        String scheme = uri.getScheme() == null ? "" : uri.getScheme().toLowerCase(Locale.ROOT);
        if (!scheme.equals("http") && !scheme.equals("https")) {
            throw new IOException("only http and https URLs are fetched, got: " + fetchKey);
        }
        HttpRequest.Builder request = HttpRequest.newBuilder(uri)
                .timeout(Duration.ofMillis(config.getRequestTimeoutMillis()))
                .GET();
        if (!StringUtils.isBlank(config.getUserAgent())) {
            request.header("User-Agent", config.getUserAgent());
        }
        for (String header : config.getRequestHeaders()) {
            int colon = header.indexOf(':');
            request.header(header.substring(0, colon).trim(), header.substring(colon + 1).trim());
        }
        HttpResponse<InputStream> response;
        try {
            response = client.send(request.build(), HttpResponse.BodyHandlers.ofInputStream());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new InterruptedIOException("interrupted fetching " + fetchKey);
        }
        record(response, metadata);
        int status = response.statusCode();
        if (status < 200 || status > 299) {
            response.body().close();
            throw new IOException("bad status code: " + status + " for " + fetchKey);
        }
        return TikaInputStream.get(response.body(), new TemporaryResources(), metadata);
    }

    private static void record(HttpResponse<InputStream> response, Metadata metadata) {
        metadata.set(HTTP_STATUS_CODE, response.statusCode());
        response.headers().firstValue("Content-Type")
                .ifPresent(type -> metadata.set(HTTP_CONTENT_TYPE, type));
        response.headers().firstValue("Content-Encoding")
                .ifPresent(encoding -> metadata.set(HTTP_CONTENT_ENCODING, encoding));
        // a length hint for the parse; the body is still read as it comes
        response.headers().firstValueAsLong("Content-Length")
                .ifPresent(length -> metadata.set(HttpHeaders.CONTENT_LENGTH,
                        Long.toString(length)));
        int redirects = 0;
        for (HttpResponse<?> previous = response.previousResponse().orElse(null);
                previous != null; previous = previous.previousResponse().orElse(null)) {
            redirects++;
        }
        metadata.set(HTTP_NUM_REDIRECTS, redirects);
        metadata.set(HTTP_TARGET_URL, response.uri().toString());
        if (metadata.get(TikaCoreProperties.RESOURCE_NAME_KEY) == null) {
            String path = response.uri().getPath();
            if (path != null && !path.isEmpty() && !path.endsWith("/")) {
                metadata.set(TikaCoreProperties.RESOURCE_NAME_KEY,
                        path.substring(path.lastIndexOf('/') + 1));
            }
        }
    }
}
