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

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.concurrent.atomic.AtomicInteger;

import com.google.protobuf.ByteString;
import io.grpc.Status;
import org.junit.jupiter.api.Test;

public class UploadPipeTest {

    private static final long STALL_MILLIS = 50;

    @Test
    void awaitContentFailsAnUploadThatSendsNothing() throws Exception {
        UploadPipe pipe = new UploadPipe(() -> { }, STALL_MILLIS);
        // an empty chunk is not content
        pipe.add(ByteString.EMPTY);

        assertFalse(pipe.awaitContent());
        assertEquals(Status.Code.RESOURCE_EXHAUSTED, pipe.failure().getCode());
        assertEquals("the client sent nothing for " + STALL_MILLIS + " ms; 0 bytes had arrived",
                pipe.failure().getDescription());
    }

    @Test
    void awaitContentLeavesTheFirstChunkToTheReader() throws Exception {
        AtomicInteger asked = new AtomicInteger();
        UploadPipe pipe = new UploadPipe(asked::incrementAndGet, STALL_MILLIS);
        pipe.add(ByteString.copyFromUtf8("first "));
        pipe.add(ByteString.copyFromUtf8("second"));
        pipe.complete();

        assertTrue(pipe.awaitContent());
        assertNull(pipe.failure());
        assertEquals("first second", new String(pipe.readAllBytes(), UTF_8));
        // one more message asked for per chunk taken
        assertEquals(2, asked.get());
    }

    @Test
    void awaitContentEndsWithAnUploadThatHasNoContent() throws Exception {
        UploadPipe pipe = new UploadPipe(() -> { }, STALL_MILLIS);
        pipe.complete();

        assertFalse(pipe.awaitContent());
        assertNull(pipe.failure());
    }

    @Test
    void awaitContentReportsAnUploadTheCallStopped() throws Exception {
        // a stall timeout the test would not sit through
        UploadPipe pipe = new UploadPipe(() -> { }, 600_000);
        Status cancelled = Status.CANCELLED.withDescription("the client cancelled the upload");
        pipe.fail(cancelled);

        assertFalse(pipe.awaitContent());
        assertSame(cancelled, pipe.failure());
    }
}
