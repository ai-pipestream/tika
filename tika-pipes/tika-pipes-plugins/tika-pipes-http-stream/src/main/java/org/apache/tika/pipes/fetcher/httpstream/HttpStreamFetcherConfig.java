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

import java.util.ArrayList;
import java.util.List;

import org.apache.tika.exception.TikaConfigException;
import org.apache.tika.plugins.PluginJson;

public class HttpStreamFetcherConfig {

    public static HttpStreamFetcherConfig load(final String json) throws TikaConfigException {
        return PluginJson.read(json, HttpStreamFetcherConfig.class);
    }

    private long connectTimeoutMillis = 30000;
    private long requestTimeoutMillis = 60000;
    private boolean followRedirects = true;
    private String userAgent;
    private List<String> requestHeaders = new ArrayList<>();

    /** How long to wait for the connection. */
    public long getConnectTimeoutMillis() {
        return connectTimeoutMillis;
    }

    public HttpStreamFetcherConfig setConnectTimeoutMillis(long connectTimeoutMillis) {
        this.connectTimeoutMillis = connectTimeoutMillis;
        return this;
    }

    /**
     * How long to wait for the response headers. The body has no deadline of its own: the
     * parse's progress timeout covers a server that stops sending.
     */
    public long getRequestTimeoutMillis() {
        return requestTimeoutMillis;
    }

    public HttpStreamFetcherConfig setRequestTimeoutMillis(long requestTimeoutMillis) {
        this.requestTimeoutMillis = requestTimeoutMillis;
        return this;
    }

    /** Follow redirects, except from https to http. */
    public boolean isFollowRedirects() {
        return followRedirects;
    }

    public HttpStreamFetcherConfig setFollowRedirects(boolean followRedirects) {
        this.followRedirects = followRedirects;
        return this;
    }

    public String getUserAgent() {
        return userAgent;
    }

    public HttpStreamFetcherConfig setUserAgent(String userAgent) {
        this.userAgent = userAgent;
        return this;
    }

    /** Headers sent with every request, each as {@code "Name: value"}. */
    public List<String> getRequestHeaders() {
        return requestHeaders;
    }

    public HttpStreamFetcherConfig setRequestHeaders(List<String> requestHeaders) {
        this.requestHeaders = requestHeaders == null ? new ArrayList<>() : requestHeaders;
        return this;
    }
}
