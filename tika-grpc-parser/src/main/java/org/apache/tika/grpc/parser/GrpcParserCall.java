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

import java.io.IOException;
import java.io.InterruptedIOException;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import com.google.protobuf.Message;
import io.grpc.CallOptions;
import io.grpc.ClientCall;
import io.grpc.MethodDescriptor;
import io.grpc.Status;
import org.xml.sax.ContentHandler;
import org.xml.sax.SAXException;

import org.apache.tika.exception.TikaException;
import org.apache.tika.io.TikaInputStream;
import org.apache.tika.metadata.Metadata;
import org.apache.tika.parser.ParseContext;
import org.apache.tika.sax.XHTMLContentHandler;

/** Runs one document through a {@link GrpcParser}'s method. */
final class GrpcParserCall<ReqT extends Message, RespT extends Message>
        extends ClientCall.Listener<RespT> implements GrpcParser.Requests<ReqT> {

    private static final AtomicInteger THREADS = new AtomicInteger();

    private static final ExecutorService SENDERS = Executors.newCachedThreadPool(r -> {
        Thread t = new Thread(r, "tika-grpc-parser-send-" + THREADS.incrementAndGet());
        t.setDaemon(true);
        return t;
    });

    private final ClientCall<ReqT, RespT> call;
    private final boolean oneRequest;
    // one reply is requested at a time, so this holds at most a reply and the close
    private final BlockingQueue<Object> inbox = new ArrayBlockingQueue<>(2);
    private final Object readyLock = new Object();
    private volatile boolean closed;
    private int sent;

    private GrpcParserCall(ClientCall<ReqT, RespT> call, MethodDescriptor.MethodType type) {
        this.call = call;
        this.oneRequest = type.clientSendsOneMessage();
    }

    static <ReqT extends Message, RespT extends Message> void run(
            GrpcParser<ReqT, RespT> parser, TikaInputStream stream, ContentHandler handler,
            Metadata metadata, ParseContext context)
            throws IOException, SAXException, TikaException {
        MethodDescriptor<ReqT, RespT> method = parser.method();
        ClientCall<ReqT, RespT> clientCall = parser.channel().newCall(method,
                CallOptions.DEFAULT.withDeadlineAfter(parser.deadlineMillis(),
                        TimeUnit.MILLISECONDS));
        GrpcParserCall<ReqT, RespT> call = new GrpcParserCall<>(clientCall, method.getType());

        XHTMLContentHandler xhtml = new XHTMLContentHandler(handler, metadata, context);
        xhtml.startDocument();
        GrpcParserOutput out = new GrpcParserOutput(metadata, context, xhtml);
        clientCall.start(call, new io.grpc.Metadata());
        clientCall.request(1);
        Future<?> sender = SENDERS.submit(() -> call.sendAll(parser, stream, metadata));
        boolean mapped = false;
        try {
            call.receive(parser, out, method.getFullMethodName());
            mapped = true;
        } finally {
            if (!mapped) {
                call.cancel("parse ended early", null);
            }
            sender.cancel(true);
        }
        xhtml.endDocument();
    }

    /**
     * A failure here cancels the call with it as the cause, so the parse fails with it; once
     * the call has ended, its status alone decides the outcome.
     */
    private void sendAll(GrpcParser<ReqT, RespT> parser, TikaInputStream stream, Metadata metadata) {
        try {
            parser.send(stream, metadata, this);
            if (sent == 0) {
                throw new TikaException(parser.method().getFullMethodName()
                        + ": the parser sent no request");
            }
            synchronized (call) {
                call.halfClose();
            }
        } catch (IOException | TikaException | RuntimeException e) {
            if (!closed) {
                cancel("could not send the document: " + e.getMessage(), e);
            }
        }
    }

    private void receive(GrpcParser<ReqT, RespT> parser, GrpcParserOutput out, String methodName)
            throws IOException, SAXException, TikaException {
        while (true) {
            Object next;
            try {
                next = inbox.take();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new InterruptedIOException(methodName + " interrupted");
            }
            if (next instanceof Status status) {
                if (!status.isOk()) {
                    throw new TikaException(methodName + " failed: " + status.getCode()
                            + (status.getDescription() == null ? ""
                                    : " " + status.getDescription()),
                            status.getCause());
                }
                return;
            }
            @SuppressWarnings("unchecked")
            RespT reply = (RespT) next;
            parser.map(reply, out);
            call.request(1);
        }
    }

    private void cancel(String message, Throwable cause) {
        synchronized (call) {
            call.cancel(message, cause);
        }
    }

    @Override
    public void send(ReqT request) throws IOException {
        if (oneRequest && sent > 0) {
            throw new IllegalStateException("this method takes exactly one request");
        }
        synchronized (readyLock) {
            while (!closed && !call.isReady()) {
                try {
                    readyLock.wait(100);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new InterruptedIOException("interrupted while sending");
                }
            }
        }
        if (closed) {
            throw new IOException("the call has ended");
        }
        synchronized (call) {
            call.sendMessage(request);
        }
        sent++;
    }

    @Override
    public void onMessage(RespT message) {
        inbox.add(message);
    }

    @Override
    public void onClose(Status status, io.grpc.Metadata trailers) {
        closed = true;
        synchronized (readyLock) {
            readyLock.notifyAll();
        }
        inbox.add(status);
    }

    @Override
    public void onReady() {
        synchronized (readyLock) {
            readyLock.notifyAll();
        }
    }
}
