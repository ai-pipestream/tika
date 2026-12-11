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
package org.apache.tika.pipes.grpc;

import static org.apache.tika.pipes.api.PipesResult.RESULT_STATUS.CLIENT_UNAVAILABLE_WITHIN_MS;
import static org.apache.tika.pipes.api.PipesResult.RESULT_STATUS.EMITTER_INITIALIZATION_EXCEPTION;
import static org.apache.tika.pipes.api.PipesResult.RESULT_STATUS.EMITTER_NOT_FOUND;
import static org.apache.tika.pipes.api.PipesResult.RESULT_STATUS.EMIT_EXCEPTION;
import static org.apache.tika.pipes.api.PipesResult.RESULT_STATUS.EMIT_SUCCESS;
import static org.apache.tika.pipes.api.PipesResult.RESULT_STATUS.EMIT_SUCCESS_PARSE_EXCEPTION;
import static org.apache.tika.pipes.api.PipesResult.RESULT_STATUS.EMIT_SUCCESS_PASSBACK;
import static org.apache.tika.pipes.api.PipesResult.RESULT_STATUS.EMPTY_OUTPUT;
import static org.apache.tika.pipes.api.PipesResult.RESULT_STATUS.FAILED_TO_INITIALIZE;
import static org.apache.tika.pipes.api.PipesResult.RESULT_STATUS.FETCHER_INITIALIZATION_EXCEPTION;
import static org.apache.tika.pipes.api.PipesResult.RESULT_STATUS.FETCHER_NOT_FOUND;
import static org.apache.tika.pipes.api.PipesResult.RESULT_STATUS.FETCH_EXCEPTION;
import static org.apache.tika.pipes.api.PipesResult.RESULT_STATUS.OOM;
import static org.apache.tika.pipes.api.PipesResult.RESULT_STATUS.PARSE_EXCEPTION_NO_EMIT;
import static org.apache.tika.pipes.api.PipesResult.RESULT_STATUS.PARSE_SUCCESS;
import static org.apache.tika.pipes.api.PipesResult.RESULT_STATUS.PARSE_SUCCESS_WITH_EXCEPTION;
import static org.apache.tika.pipes.api.PipesResult.RESULT_STATUS.PARTIAL_TIMEOUT;
import static org.apache.tika.pipes.api.PipesResult.RESULT_STATUS.PAYLOAD_LIMIT_EXCEEDED;
import static org.apache.tika.pipes.api.PipesResult.RESULT_STATUS.PRESET_NOT_FOUND;
import static org.apache.tika.pipes.api.PipesResult.RESULT_STATUS.TEMP_LIMIT_REACHED;
import static org.apache.tika.pipes.api.PipesResult.RESULT_STATUS.TIMEOUT;
import static org.apache.tika.pipes.api.PipesResult.RESULT_STATUS.UNPACK_LIMIT_REACHED;
import static org.apache.tika.pipes.api.PipesResult.RESULT_STATUS.UNSPECIFIED_CRASH;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.EnumMap;
import java.util.EnumSet;
import java.util.Map;
import java.util.Set;

import io.grpc.Status;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.mockito.Mockito;

import org.apache.tika.grpc.v2.FetchAndParseRequest;
import org.apache.tika.grpc.v2.FetchAndParseResponse;
import org.apache.tika.grpc.v2.ParseStatus;
import org.apache.tika.metadata.HttpHeaders;
import org.apache.tika.metadata.Metadata;
import org.apache.tika.parser.ParseContext;
import org.apache.tika.pipes.api.PipesResult;
import org.apache.tika.pipes.api.PipesResult.RESULT_STATUS;

/**
 * What a v2 client sees for every pipes result status: a gRPC status when the server could
 * not take the request, otherwise a Document whose status says how the parse went. When
 * tika-pipes adds a status, {@link #everyPipesStatusHasADecidedV2Answer()} fails until
 * someone decides its answer here and in {@code TikaGrpcV2ServerImpl.serviceFailure} or
 * {@code DocumentBuilder.mapPipesStatus}, instead of it silently becoming FAILED.
 */
class TikaGrpcV2StatusContractTest {

    private static final Map<RESULT_STATUS, Object> CONTRACT = new EnumMap<>(RESULT_STATUS.class);

    static {
        // the server could not take the request: a retry policy keys on these
        CONTRACT.put(CLIENT_UNAVAILABLE_WITHIN_MS, Status.Code.RESOURCE_EXHAUSTED);
        CONTRACT.put(FAILED_TO_INITIALIZE, Status.Code.UNAVAILABLE);
        CONTRACT.put(FETCHER_INITIALIZATION_EXCEPTION, Status.Code.UNAVAILABLE);
        CONTRACT.put(EMITTER_INITIALIZATION_EXCEPTION, Status.Code.UNAVAILABLE);
        CONTRACT.put(FETCHER_NOT_FOUND, Status.Code.NOT_FOUND);
        CONTRACT.put(EMITTER_NOT_FOUND, Status.Code.NOT_FOUND);
        CONTRACT.put(PRESET_NOT_FOUND, Status.Code.NOT_FOUND);
        // this document failed; sending the same bytes again would most likely fail again
        CONTRACT.put(FETCH_EXCEPTION, ParseStatus.Status.STATUS_FAILED);
        CONTRACT.put(EMIT_EXCEPTION, ParseStatus.Status.STATUS_FAILED);
        CONTRACT.put(PAYLOAD_LIMIT_EXCEEDED, ParseStatus.Status.STATUS_FAILED);
        CONTRACT.put(TEMP_LIMIT_REACHED, ParseStatus.Status.STATUS_FAILED);
        CONTRACT.put(UNPACK_LIMIT_REACHED, ParseStatus.Status.STATUS_FAILED);
        CONTRACT.put(OOM, ParseStatus.Status.STATUS_FAILED);
        CONTRACT.put(TIMEOUT, ParseStatus.Status.STATUS_FAILED);
        CONTRACT.put(UNSPECIFIED_CRASH, ParseStatus.Status.STATUS_FAILED);
        CONTRACT.put(PARSE_EXCEPTION_NO_EMIT, ParseStatus.Status.STATUS_FAILED);
        // parsed, with something lost on the way
        CONTRACT.put(PARSE_SUCCESS_WITH_EXCEPTION, ParseStatus.Status.STATUS_PARTIAL);
        CONTRACT.put(EMIT_SUCCESS_PARSE_EXCEPTION, ParseStatus.Status.STATUS_PARTIAL);
        CONTRACT.put(PARTIAL_TIMEOUT, ParseStatus.Status.STATUS_PARTIAL);
        // parsed
        CONTRACT.put(PARSE_SUCCESS, ParseStatus.Status.STATUS_SUCCESS);
        CONTRACT.put(EMPTY_OUTPUT, ParseStatus.Status.STATUS_SUCCESS);
        CONTRACT.put(EMIT_SUCCESS, ParseStatus.Status.STATUS_SUCCESS);
        CONTRACT.put(EMIT_SUCCESS_PASSBACK, ParseStatus.Status.STATUS_SUCCESS);
    }

    private TikaGrpcServerImpl v1;
    private TikaGrpcV2ServerImpl v2;

    @BeforeEach
    void setUp() {
        v1 = Mockito.mock(TikaGrpcServerImpl.class);
        Mockito.when(v1.denyPerRequestConfig(Mockito.any(), Mockito.any(), Mockito.any()))
                .thenReturn(false);
        Mockito.when(v1.buildRequestParseContext(Mockito.any(), Mockito.any(), Mockito.any(),
                Mockito.any())).thenReturn(new ParseContext());
        v2 = new TikaGrpcV2ServerImpl(v1);
    }

    @Test
    void everyPipesStatusHasADecidedV2Answer() {
        Set<RESULT_STATUS> undecided = EnumSet.allOf(RESULT_STATUS.class);
        undecided.removeAll(CONTRACT.keySet());
        assertTrue(undecided.isEmpty(), "pipes statuses with no decided v2 answer: "
                + undecided + ". Decide whether each is a server failure (a gRPC status in "
                + "TikaGrpcV2ServerImpl.serviceFailure) or a Document status "
                + "(DocumentBuilder.mapPipesStatus), then add it to CONTRACT.");
    }

    @ParameterizedTest
    @EnumSource(RESULT_STATUS.class)
    void v2AnswersEachPipesStatusAsDecided(RESULT_STATUS pipesStatus) {
        Object expected = CONTRACT.get(pipesStatus);
        Metadata primary = null;
        if (pipesStatus.getCategory() == PipesResult.CATEGORY.SUCCESS
                && pipesStatus != PARSE_EXCEPTION_NO_EMIT) {
            primary = new Metadata();
            primary.set(HttpHeaders.CONTENT_TYPE, "text/plain");
        }
        Mockito.when(v1.runPublicFetchAndParse(Mockito.any(), Mockito.any(), Mockito.any(),
                Mockito.any())).thenReturn(new TikaGrpcServerImpl.FetchParseOutcome(
                "doc", pipesStatus.name(), null, null, Map.of(), primary, 1L));
        TikaGrpcV2ServerImplTest.Recording<FetchAndParseResponse> observer =
                new TikaGrpcV2ServerImplTest.Recording<>();

        v2.fetchAndParse(FetchAndParseRequest.newBuilder()
                .setFetcherId("fs").setFetchKey("doc").build(), observer);

        if (expected instanceof Status.Code code) {
            assertEquals(0, observer.replies.size(), pipesStatus + " must not send a Document");
            assertEquals(0, observer.completions, pipesStatus + " must not complete the call");
            assertEquals(1, observer.errors.size(), pipesStatus + " must close with one error");
            Status status = Status.fromThrowable(observer.errors.get(0));
            assertEquals(code, status.getCode(), pipesStatus.name());
            assertFalse(status.getDescription() == null || status.getDescription().isBlank(),
                    pipesStatus + " must say why in the status description");
            // only a busy server says when to retry; any other failure will happen again
            assertEquals(pipesStatus == CLIENT_UNAVAILABLE_WITHIN_MS,
                    TikaGrpcV2ServerImplTest.retryDelay(observer.errors.get(0)) != null,
                    pipesStatus + ": RetryInfo");
        } else {
            assertEquals(0, observer.errors.size(), pipesStatus + ": " + observer.errors);
            assertEquals(1, observer.replies.size(), pipesStatus.name());
            assertEquals(1, observer.completions, pipesStatus.name());
            ParseStatus status = observer.replies.get(0).getDocument().getStatus();
            assertEquals(expected, status.getStatus(), pipesStatus.name());
            assertEquals(pipesStatus.name(), status.getPipesStatus());
            if (status.getStatus() != ParseStatus.Status.STATUS_SUCCESS) {
                assertFalse(status.getErrorsList().isEmpty(),
                        "a " + status.getStatus() + " Document must say why, even when pipes "
                                + "gave no message: " + pipesStatus);
            }
        }
    }
}
