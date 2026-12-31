<!--
  Licensed to the Apache Software Foundation (ASF) under one or more
  contributor license agreements.  See the NOTICE file distributed with
  this work for additional information regarding copyright ownership.
  The ASF licenses this file to You under the Apache License, Version 2.0
  (the "License"); you may not use this file except in compliance with
  the License.  You may obtain a copy of the License at

      http://www.apache.org/licenses/LICENSE-2.0

  Unless required by applicable law or agreed to in writing, software
  distributed under the License is distributed on an "AS IS" BASIS,
  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
  See the License for the specific language governing permissions and
  limitations under the License.
-->

# A gRPC service as a Tika parser

A Tika parser does not have to be Java code inside Tika. If you have a service that
reads a format, written in Rust, Go, Python or anything else that can serve gRPC, a
small jar makes it an ordinary Tika parser. Tika picks it by media type, runs it in the
pipes worker like any other parser, and parses whatever it finds inside the document
with its own parsers. The service keeps its own `.proto` files, and Tika never reads
them.

This page explains how the parts fit together and why the calls stream. To build one
step by step, follow the
[FastWARC tutorial](../../docs/modules/ROOT/pages/using-tika/grpc/grpc-parsers.adoc).
It puts [fastwarc-grpc](https://github.com/chatnoir-eu/chatnoir-resiliparse/tree/develop/fastwarc-grpc),
a WARC reader written in Rust, behind Tika.

![A client sends a document to tika-grpc. The forked worker routes it to your jar, which streams it to your service and maps each reply back into Tika. Embedded documents travel back to the client as typed documents.](images/grpc-parser-overview.svg)

Blue is the document going in, green is what comes back. Both move at the same time:
the first pages of a web archive are back at the client while the rest of the archive
is still on its way in.

## Why put a parser behind gRPC

- **The parser already exists as a service.** A team runs a WARC reader, a spreadsheet
  reader or an OCR model, and wants Tika's type detection, recursion and output around
  it without rewriting it.
- **The best implementation is in another language.** The service stays in that
  language. Nothing is ported to Java and nothing is loaded into Tika's JVM through JNI.
- **It should not share Tika's process.** It needs a GPU or a lot of native memory, or
  it is deployed and scaled on its own.

Tika can already hand a document to a command line tool with the external parser. This
does the same for a service that stays running, with typed messages in both directions
and with streaming.

## The pieces

| Piece | Language | Who writes it | What it knows |
|---|---|---|---|
| Your service | any that can serve gRPC | you, or it already exists | its format and its own `.proto` |
| Your jar | Java | `protoc` writes the stubs, you write one class | the service's messages and Tika's `Metadata` |
| `tika-grpc-parser` | Java | part of Tika | how to run one gRPC call for one document |
| The rest of Tika | Java | nobody: `tika-core` is not changed | that a `Parser` exists for a media type |

The line between Tika and the service runs through the interface:

```java
public interface GrpcParser<ReqT extends Message, RespT extends Message> extends Parser
```

To Tika the request and the reply are protobuf `Message`s and the call is a
`MethodDescriptor` from the generated stubs. That is all it knows about the service.
The jar is compiled against the service's generated classes, so every field it reads
is typed at compile time. There is no reflection, no descriptor to register and no
generic payload to unpack.

The service can be written in any language. The jar cannot: it runs inside Tika, so it
is Java. In practice that means generated stubs and one class. The FastWARC parser is
under 300 lines, and most of them copy WARC headers into metadata keys.

## What you write

One class with five methods:

| Method | What it says |
|---|---|
| `types()` | which media types go to the service |
| `method()` | which gRPC method to call, taken from the generated stubs |
| `target()` | where the service listens, such as `localhost:50060` |
| `send(stream, metadata, requests)` | how the document becomes requests: one for a unary method, any number of chunks for a streaming one |
| `map(reply, out)` | what one reply means: metadata, text and embedded documents |

Here is the whole parser for a small unary service that splits a text into sections,
adapted from the one in the module's tests:

```java
public class SectionsParser implements GrpcParser<SplitRequest, SplitResponse> {

    static final Property SECTIONS = Property.externalInteger("sections:count");

    @Override
    public Set<MediaType> types() {
        return Set.of(MediaType.text("x-sections"));
    }

    @Override
    public MethodDescriptor<SplitRequest, SplitResponse> method() {
        return SectionServiceGrpc.getSplitMethod();
    }

    @Override
    public String target() {
        return "localhost:50070";
    }

    @Override
    public void send(TikaInputStream stream, Metadata metadata, Requests<SplitRequest> requests)
            throws IOException {
        requests.send(SplitRequest.newBuilder().setText(ByteString.readFrom(stream)).build());
    }

    @Override
    public void map(SplitResponse reply, GrpcParserOutput out)
            throws IOException, SAXException, TikaException {
        out.metadata().set(SECTIONS, reply.getSectionsCount());
        for (Section section : reply.getSectionsList()) {
            out.text(section.getHeading());
            Metadata child = out.newMetadata();
            child.set(TikaCoreProperties.TITLE, section.getHeading());
            out.embedded(child, new ByteArrayInputStream(section.getBody().getBytes(UTF_8)));
        }
    }
}
```

`map` is the same job every Tika parser does: write metadata, write text, hand embedded
documents on. Only the input differs. It is a typed reply instead of a byte stream.

## How Tika finds it

1. The jar lists the class in `META-INF/services/org.apache.tika.parser.Parser`. That
   is the service file Tika already reads to find its own parsers.
2. The jar and `tika-grpc-parser` go into the directory named by `-Dtika.extras.dir`
   (`/tika-extras` in the Docker image). Tika adds the jars there to parser discovery
   and to the classpath of the forked pipes workers.
3. A document whose detected type is in `types()` goes to the parser. A parser outside
   the `org.apache.tika` packages wins over Tika's own parser for the same type, so
   `FastWarcParser` takes WARC files over from `WARCParser` as soon as the jar is there.

No parser list is edited and no configuration names the class. Take the jar out and
Tika is back to its own parsers.

## One call

![The send method streams the document to the service in chunks on its own thread. Replies come back one at a time. The map method turns each reply into metadata, text and embedded documents. Tika parses each embedded document before map returns, and only then asks the service for the next reply.](images/grpc-parser-call.svg)

`GrpcParser.parse` is already written. For each document it opens the call with a
deadline (`deadlineMillis()`, five minutes unless the parser says otherwise) and then:

1. A sender thread runs your `send`. For a streaming method it sends a chunk at a
   time, and `requests.send` waits while the connection is full, so a large document
   is never read into memory.
2. The parsing thread takes one reply and calls your `map`.
3. When `map` hands on an embedded document with `out.embedded(metadata, bytes)`, Tika
   detects its type and parses it with its own parser for that type, before `map`
   returns. A page from a WARC goes through the HTML parser, a PDF through the PDF
   parser.
4. Only then does Tika ask the service for the next reply.

Steps 1 and 2 to 4 run at the same time: replies are mapped while the rest of the
document is still being sent. If `map` throws, the document cannot be read, or the
deadline passes, Tika cancels the call, so the service stops working on a document
nobody is waiting for. A unary method is the same picture with one request and one
reply.

## Typed values

The parser declares each key it writes as a typed Tika `Property`:

```java
public static final Property STREAM_POS = Property.externalInteger("fastwarc:stream-pos");
public static final Property RECORD_DATE = Property.externalDate("fastwarc:record-date");
```

Those declarations carry through to the v2 `Document`, where the values arrive as
integers and timestamps and not as strings:

```json
{ "key": "fastwarc:stream-pos",  "value": { "integers":   { "values": ["0"] } } }
{ "key": "fastwarc:record-date", "value": { "timestamps": { "values": ["2019-12-10T10:00:01Z"] } } }
```

The tika-grpc server never loads the plugin's classes. The worker reports the types of
the keys it wrote along with the values, which is switched on with
`"metadata-list": {"typedValues": true}` in the Tika config.

## Why the calls stream

A crawl archive holds tens of thousands of pages. With a unary call every one of them
is in memory, in the worker and again in the server, before the client sees the first.
The streaming RPCs send each embedded document as soon as it is parsed and the
container's `Document` last.

![With a unary call the client has nothing until the parse is done, and memory grows with the file. With a streaming call each record reaches the client as soon as it is parsed, and only a few records are held at any time.](images/grpc-parser-unary-vs-streaming.svg)

| RPC | Request | Reply |
|---|---|---|
| `ParseBytes` | one message with all the bytes | one `Document` holding every embedded document |
| `FetchAndParse` | a fetch key | the same |
| `ParseBytesStream` | a header, then the bytes in chunks of any size | each embedded document as it is parsed, then the `Document` |
| `FetchAndParseStream` | a fetch key | the same stream |

What streaming changes:

- **The first result is early.** It arrives when the first record is parsed, not when
  the last one is.
- **Memory stays flat.** A few records are held at each step, whatever the size of the
  archive.
- **Nothing has to fit one message.** Forty thousand pages come back as forty thousand
  small messages, and neither side needs a message limit sized for the whole archive.
  The upload as a whole is still capped by `parseBytesMaxContentBytes`, 256 MiB by
  default.
- **A failure keeps what was finished.** If the service fails halfway, the client
  already has the records before the failure, and the `Document` that follows carries
  the error.
- **This is not only for gRPC parsers.** The streaming RPCs work for every container
  Tika parses recursively: a zip, an mbox, a PDF with attachments.

Measured on a generated crawl of 40,000 pages (35 MB as `.warc.gz`, 103 MB
uncompressed) through FastWARC, with the server at `-Xmx96m` and the worker at
`-Xmx256m`:

| RPC | First page at the client | All 40,000 pages | Outcome |
|---|---|---|---|
| `FetchAndParse` | none | none | the 256 MB worker ran out of memory |
| `FetchAndParseStream` | 0.3 to 2.8 s | 12 to 20 s | server heap near 36 MB after GC |
| `ParseBytesStream` | 0.5 s | 14 s | no file written by the server, the worker or FastWARC |

### Backpressure

Each hop holds a small, fixed number of pieces and asks for the next only when it has
room. A slow reader at one end slows the sender at the other, and nothing in between
fills up.

![Every hop between the client, tika-grpc, the worker and the service holds a small, fixed number of pieces. When the client stops reading, the buffers fill one after another back to the upload, and each hop waits. When the client reads again, they drain.](images/grpc-parser-backpressure.svg)

| Hop | Held at most | Who waits |
|---|---|---|
| client to tika-grpc, the upload | 4 chunks | the client: tika-grpc asks gRPC for another chunk only when one is taken |
| tika-grpc to worker | 32 pieces of 256 KiB (8 MiB, `pipes.streamedBytesWindowBytes`) | tika-grpc: the worker asks for a piece only when the parser reads |
| worker to service | what the connection takes | `requests.send` in your parser |
| service to worker | 1 reply | the service, until `map` has returned |
| worker to tika-grpc | 16 finished documents | the parse |
| tika-grpc to client | nothing | tika-grpc reads nothing more from the worker until gRPC has room to send |

These are the counts Tika holds. On the three gRPC hops the transport adds its own
flow-control window, which is also fixed and does not grow with the document.

A client that reads nothing at all for `streamStallTimeoutMillis` (60 s by default) is
cut off with `RESOURCE_EXHAUSTED`, so a stuck client cannot hold a worker forever.

### Nothing on disk

On the streaming paths the document never becomes a file.

![A spooled document is written to a temporary file in full and then read back by the parser. A streamed document goes from the socket to the parser through a window of 32 pieces held in memory, and no file is written.](images/grpc-parser-no-disk.svg)

There are three reasons to care:

- **Security.** A temporary file is a copy of the document at rest that nobody asked
  for. Tika deletes it when the parse ends, but a JVM that is killed hard in the middle
  of a parse deletes nothing, and the file stays.
- **It buys nothing here.** A spooled upload cannot be resumed after a crash. The
  request is gone with the process, and the client sends the bytes again either way.
- **Speed.** Every byte is written and then read back.

This holds on three paths: `ParseBytesStream`, `FetchAndParseStream` with the
`http-stream-fetcher`, and `FetchAndParseStream` with the file-system fetcher, which
reads the file where it is. An strace of the server, the worker and FastWARC during
the 40,000-page crawl showed no file created, written, renamed or removed on any of
them, and the test `parsingWritesNoFiles` watches both temp directories on every build.

Elsewhere Tika still writes files, and none of that is changed:

- unary `ParseBytes` with content above `pipes.maxInlineBytes` (10 MiB by default)
- Tika's `http-fetcher`, which saves each response before the parse
- parsers that need random access, such as PDF and the zip-based Office formats, which
  ask Tika for a file and get one
- `ImageParser`, through ImageIO's cache file
- digesters, when configured, which read the whole stream before the parse

## Limits

- **The jar is Java.** Any language for the service, Java for the stubs and the
  mapping.
- **The extras directory is trusted.** Whatever is in it runs with the full rights of
  the Tika process, like Tika's own `lib` directory.
- **The default channel is plaintext.** Override `channel()` for TLS or credentials.
- **The parser runs in the forked worker.** Settings reach it through environment
  variables, which the worker inherits, or through `pipes.forkedJvmArgs`. The server's
  `-D` properties do not.
- **Tika does not retry the call.** A service that is down or answers with an error is
  a failed parse: the `Document` comes back `STATUS_FAILED` with the gRPC status in its
  errors.
- **Only recursive parses stream.** That is `RMETA`, the default.
- **One embedded document is in memory at a time.** The FastWARC parser holds one
  record's payload, cuts it at 64 MiB and marks the record as truncated.
- **The v2 service is experimental.**

## Where the code is

| What | Where |
|---|---|
| The interface and the call | [`tika-grpc-parser`](../../tika-grpc-parser): `GrpcParser`, `GrpcParserCall`, `GrpcParserOutput`, `GrpcChannels` |
| The worked example | [`tika-grpc-parser-fastwarc`](../../tika-grpc-parser-fastwarc): `FastWarcParser`, built with `-Pfastwarc-parser` |
| A toy service, unary and streaming | [`tika-grpc-parser/src/test`](../../tika-grpc-parser/src/test/java/org/example/sections): `SectionsParser`, `StreamingSectionsParser` |
| Embedded documents out of the worker as they finish | `tika-pipes-core`: `EmbeddedStream`, `EmbeddedResultListener` |
| The upload into the worker without a file | `tika-pipes-core`: `RemoteContent`, `StreamedBytes`; `tika-grpc`: `UploadPipe` |
| The streaming RPCs | `tika-grpc`: `TikaGrpcV2ServerImpl`, `StreamingReply`; the proto is in `tika-grpc-api` |
| HTTP fetch without a file | `tika-pipes-http-stream`: `HttpStreamFetcher` |
| The tests | `GrpcParserTest`, `FastWarcParserTest`, `FastWarcParserLiveTest`, `TikaGrpcV2StreamingTest` |

[parse-bytes.md](parse-bytes.md) has the settings, the error codes and the details of
the streaming RPCs. [v2-document-contract.md](v2-document-contract.md) describes the
typed `Document`.
