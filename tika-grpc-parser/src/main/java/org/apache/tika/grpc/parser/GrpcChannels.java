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
package org.apache.tika.grpc.parser;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;

import io.grpc.Grpc;
import io.grpc.InsecureChannelCredentials;
import io.grpc.ManagedChannel;

/** One shared plaintext channel per target, shut down when the JVM exits. */
public final class GrpcChannels {

    /** Replies may be larger than gRPC's 4 MiB default; the service bounds its own. */
    static final int MAX_INBOUND_MESSAGE_BYTES = 64 * 1024 * 1024;

    private static final Map<String, ManagedChannel> CHANNELS = new ConcurrentHashMap<>();

    static {
        Runtime.getRuntime().addShutdownHook(new Thread(GrpcChannels::shutdown,
                "tika-grpc-parser-channels"));
    }

    private GrpcChannels() {
    }

    /** The shared channel to {@code target}, created on first use. */
    public static ManagedChannel get(String target) {
        return CHANNELS.computeIfAbsent(target, t -> Grpc.newChannelBuilder(t,
                        InsecureChannelCredentials.create())
                .maxInboundMessageSize(MAX_INBOUND_MESSAGE_BYTES)
                .build());
    }

    private static void shutdown() {
        for (ManagedChannel channel : CHANNELS.values()) {
            channel.shutdown();
        }
        for (ManagedChannel channel : CHANNELS.values()) {
            try {
                channel.awaitTermination(5, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            }
        }
    }
}
