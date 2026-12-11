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

import java.time.Duration;
import java.util.Optional;

import com.google.protobuf.Any;
import com.google.protobuf.InvalidProtocolBufferException;
import com.google.rpc.RetryInfo;
import io.grpc.Status;
import io.grpc.protobuf.StatusProto;

import org.apache.tika.grpc.v2.Document;

/**
 * How a client should treat each v2 answer. The service keeps two kinds of failure apart:
 * a fact about the server is a gRPC status, a fact about the document is in the Document.
 * <ul>
 *   <li>{@code RESOURCE_EXHAUSTED} with a {@code google.rpc.RetryInfo} (no worker or
 *   ParseBytes place free): retry, no sooner than the delay it gives. Without one it means the
 *   request is over a limit, such as ParseBytes content over the server's maximum: do not
 *   retry, it will fail again.</li>
 *   <li>{@code UNAVAILABLE} (the pipes runtime, a fetcher or the server is down): retry with
 *   backoff, here or on another server.</li>
 *   <li>{@code DEADLINE_EXCEEDED}: the client gave up waiting; retrying is safe, because a
 *   parse has no side effects, but give the next try a longer deadline.</li>
 *   <li>{@code NOT_FOUND}, {@code INVALID_ARGUMENT}, {@code PERMISSION_DENIED}: the request is
 *   wrong. Retrying cannot help.</li>
 *   <li>A Document with {@code STATUS_FAILED}: this document could not be fetched or parsed
 *   (broken, too big, crashed a worker). The same bytes will most likely fail again, so do not
 *   retry; record {@code status.errors}.</li>
 *   <li>{@code STATUS_PARTIAL}: usable, with something lost; {@code status.errors} says
 *   what.</li>
 * </ul>
 */
public final class RetryPolicy {

    public enum Decision {
        /** Use the Document. */
        ACCEPT,
        /** Try the same request again after a backoff. */
        RETRY,
        /** Stop: retrying cannot change the answer. */
        GIVE_UP
    }

    private RetryPolicy() {
    }

    public static Decision decide(Document document) {
        return switch (document.getStatus().getStatus()) {
            case STATUS_SUCCESS, STATUS_PARTIAL -> Decision.ACCEPT;
            default -> Decision.GIVE_UP;
        };
    }

    /** For a call that failed with a gRPC status. */
    public static Decision decide(Throwable failure) {
        return switch (Status.fromThrowable(failure).getCode()) {
            case RESOURCE_EXHAUSTED ->
                    retryDelay(failure).isPresent() ? Decision.RETRY : Decision.GIVE_UP;
            case UNAVAILABLE, DEADLINE_EXCEEDED -> Decision.RETRY;
            default -> Decision.GIVE_UP;
        };
    }

    /**
     * The wait the server asked for with a {@code google.rpc.RetryInfo} in the status
     * details, if it sent one.
     */
    public static Optional<Duration> retryDelay(Throwable failure) {
        com.google.rpc.Status details = StatusProto.fromThrowable(failure);
        if (details == null) {
            return Optional.empty();
        }
        for (Any detail : details.getDetailsList()) {
            if (detail.is(RetryInfo.class)) {
                try {
                    com.google.protobuf.Duration delay =
                            detail.unpack(RetryInfo.class).getRetryDelay();
                    return Optional.of(Duration.ofSeconds(delay.getSeconds(), delay.getNanos()));
                } catch (InvalidProtocolBufferException e) {
                    return Optional.empty();
                }
            }
        }
        return Optional.empty();
    }
}
