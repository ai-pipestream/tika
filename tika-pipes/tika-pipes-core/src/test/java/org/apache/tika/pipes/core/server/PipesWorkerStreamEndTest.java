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
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTimeout;

import java.time.Duration;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import org.apache.tika.io.TikaInputStream;
import org.apache.tika.metadata.Metadata;
import org.apache.tika.metadata.TikaCoreProperties;
import org.apache.tika.parser.ParseContext;
import org.apache.tika.pipes.api.FetchEmitTuple;
import org.apache.tika.pipes.api.ParseMode;
import org.apache.tika.pipes.api.PipesResult;
import org.apache.tika.pipes.api.emitter.EmitKey;
import org.apache.tika.pipes.api.fetcher.FetchKey;
import org.apache.tika.pipes.core.TrackingFetcherManager;

/** The end of the parse ends the wait for the next embedded document. */
@Timeout(10)
public class PipesWorkerStreamEndTest {

    private static final long WAIT_MILLIS = 5000;
    private static final Duration AT_ONCE = Duration.ofMillis(WAIT_MILLIS / 2);

    private final EmbeddedStream stream = new EmbeddedStream(new ParseContext(), m -> m);

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    public void aWaitingReaderWakesWhenTheParseEnds(boolean parseThrows) throws Exception {
        Thread reader = Thread.currentThread();
        PipesWorker worker = worker(() -> {
            while (reader.getState() != Thread.State.TIMED_WAITING) {
                Thread.sleep(1);
            }
            if (parseThrows) {
                throw new IllegalStateException("parser blew up");
            }
        });
        ExecutorService parseThread = Executors.newSingleThreadExecutor();
        try {
            Future<PipesResult> result = parseThread.submit(worker);
            assertNoWait();
            if (parseThrows) {
                Throwable cause =
                        assertThrows(ExecutionException.class, result::get).getCause();
                assertEquals("parser blew up", cause.getMessage());
            } else {
                assertEquals(PipesResult.RESULT_STATUS.EMPTY_OUTPUT, result.get().status());
            }
        } finally {
            parseThread.shutdownNow();
        }
    }

    @Test
    public void aQueueLeftFullDoesNotCostAWait() throws Exception {
        worker(() -> {
            for (int i = 0; i < EmbeddedStream.CAPACITY; i++) {
                Metadata embedded = new Metadata();
                embedded.set(TikaCoreProperties.EMBEDDED_ID, Integer.toString(i));
                stream.put(embedded);
            }
        }).call();

        for (int i = 0; i < EmbeddedStream.CAPACITY; i++) {
            assertEquals(Integer.toString(i), stream.poll().get(TikaCoreProperties.EMBEDDED_ID));
        }
        assertNoWait();
    }

    private void assertNoWait() {
        assertTimeout(AT_ONCE,
                () -> assertNull(stream.poll(WAIT_MILLIS, TimeUnit.MILLISECONDS)));
    }

    private PipesWorker worker(Parse parse) throws Exception {
        TrackingFetcherManager manager = new TrackingFetcherManager();
        manager.saveComponent(TrackingFetcherManager.config("f"));
        TaskLeases leases = new TaskLeases(manager, null);
        ParseHandler parseHandler = new ParseHandler(null, null, null, null, null, null,
                ParseMode.RMETA) {
            @Override
            PipesWorker.ParseDataOrPipesResult parseWithStream(FetchEmitTuple t,
                    TikaInputStream tis, Metadata metadata, ParseContext ctx) {
                try {
                    parse.run();
                } catch (InterruptedException e) {
                    throw new IllegalStateException(e);
                }
                return new PipesWorker.ParseDataOrPipesResult(null,
                        new PipesResult(PipesResult.RESULT_STATUS.EMPTY_OUTPUT));
            }
        };
        FetchEmitTuple tuple = new FetchEmitTuple("id", new FetchKey("f", "k"),
                new EmitKey("e", "k"), new Metadata(), new ParseContext(),
                FetchEmitTuple.ON_PARSE_EXCEPTION.EMIT);
        ParseContext parseContext = new ParseContext();
        parseContext.set(EmbeddedStream.class, stream);
        return new PipesWorker(tuple, parseContext, null, leases,
                new FetchHandler(null, leases), parseHandler,
                new EmitHandler(null, null, null, null, leases, 0), null, ParseMode.RMETA);
    }

    private interface Parse {
        void run() throws InterruptedException;
    }
}
