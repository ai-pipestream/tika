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

# ParseBytes (TIKA-4795)

`TikaV2Service.ParseBytes` parses bytes sent in the request and returns the same
`Document` as FetchAndParse (see [v2-document-contract.md](v2-document-contract.md)).
This page covers why it exists and how it behaves; the settings table is in
[the module README](../README.md#parsebytes).

## Why

A crawler has already downloaded the page. Asking Tika to fetch it again costs a
second request, and the second fetch can get something different: a redirect, a new
cookie, a login page, rotated content. ParseBytes parses exactly the bytes the caller
captured, so the parse and the crawl record describe the same thing.

## Request

| Field | Use |
|---|---|
| `content` | the bytes; required |
| `resource_name` | a file name, used as a detection hint and returned as `origin.filename` |
| `correlation_id` | returned unchanged as `Document.id` |
| `source_uri`, `effective_uri`, `base_uri` | the caller's URIs for the bytes, returned in `origin`; Tika never dereferences them |
| `truncated` | the caller cut the bytes short |
| `parse_context_json` | per-request parse settings, under the same `allowPerRequestConfig` rule as FetchAndParse |

The proto change is additive: the RPC, its request and response, and four new
`SourceOrigin` fields (5 to 8).

## ParseBytesStream

`ParseBytesStream` takes the same request as a stream: a `header` with every field
but `content`, then the bytes as any number of `chunk` messages. A client can send a
large file without building one big message, and needs no inbound limit above its
chunk size. The header takes a place under `parseBytesMaxConcurrent`. The parse starts
with the first chunk and reads the upload as it arrives: the server hashes each chunk,
holds at most four of them, and the worker asks for the next piece when it needs it.
Nothing is written to disk and the server never holds the whole upload. A parser that
reads faster than the client sends waits for it; a client that sends nothing for
`streamStallTimeoutMillis` is `RESOURCE_EXHAUSTED`. More bytes than
`parseBytesMaxContentBytes` end the call with `RESOURCE_EXHAUSTED` as soon as the chunk
that crosses the limit arrives. A parser that stops early (a format that knows its
length) leaves the rest unread; the server still reads it to the end, so `byte_size`
and `sha256` are those of the whole upload. A chunk before the header, or a second
header, is `INVALID_ARGUMENT`; so is a stream that closes with no content.

The answer is a stream too, and starts while the parse is still running: one message
per embedded document, sent as soon as the worker finishes it, then the `Document`
last, with `embedded` left empty. A WARC's first record reaches the client while the
rest of the file is still being parsed, and a crawl with forty thousand pages comes
back as forty thousand small messages instead of one very large one.
`FetchAndParseStream` does the same for a fetched file. See
[Streaming embedded documents](#streaming-embedded-documents).

## How the bytes reach the worker

Parsing happens in the forked pipes workers, as for FetchAndParse. Content up to
`pipes.maxInlineBytes` goes to the worker with the request, the way tika-server
passes a request body. Larger content is written to a temporary file and read by a
file-system fetcher the server registers under a reserved id starting with `__`. The
fetcher RPCs treat `__` ids as unknown and `SaveFetcher` refuses them, so a client
cannot see or replace it. Since TIKA-5001 step 1 that fetcher comes from the config
file and never enters the config store. The file is deleted when the parse ends.

ParseBytesStream does not use a file. The worker reads the upload through the pipes
connection, asking the server for up to 32 pieces of 256 KiB at a time (8 MiB, set with
`pipes.streamedBytesWindowBytes`), and the server answers each from the chunks the client
has sent. Each piece that arrives counts
as progress for the pipes timeouts. This works in both pipes server modes. Tika's own
digesters, when configured, still read the whole stream before the parse and may spill
it to a temporary file; the default gRPC config sets none.

ParseBytes never emits.

## Limits and memory

ParseBytes is the obvious way to push a lot of memory into the server, so it is
bounded at each step.

| Setting | Default | What it bounds |
|---|---|---|
| `parseBytesMaxContentBytes` | 256 MiB | the `content` field; over it is `RESOURCE_EXHAUSTED` with no `RetryInfo` |
| `maxInboundMessageBytes` | content limit + 1 MiB | the whole gRPC message, applied by gRPC before Tika sees it |
| `parseBytesMaxConcurrent` | 2 x `pipes.numClients` | requests in progress; one more is `RESOURCE_EXHAUSTED` with a `RetryInfo`, before its bytes are spooled |

The 256 MiB default is there because web-crawl WARCs of 100 MB and more are normal.
A request keeps its place under `parseBytesMaxConcurrent` until its reply is sent,
so hashing and fallback detection are bounded too. With the defaults, up to 8 requests
of 256 MiB can be held at once, in heap and in the spool directory; a ParseBytesStream
call holds at most four chunks in the server whatever its size. The server warns
at startup when the heap is below that product or three times the inbound limit, or
when the spool directory has less free space. On a small host, lower the concurrency
or the content limit.

Empty content is `INVALID_ARGUMENT`. A spool write that fails (disk full) is
`RESOURCE_EXHAUSTED` with a `RetryInfo`: the server's disk, not the request, so it may
work later or on another server. Busy pool, startup failures and cancel behave as in v2
FetchAndParse.

The rule a client can rely on: `RESOURCE_EXHAUSTED` with a `google.rpc.RetryInfo` in
the status details means the server was busy or short of a resource, so retry, no
sooner than its delay. Without one it means this request is over a limit, ParseBytes'
own or gRPC's inbound message limit, and will fail again.

## What ParseBytes adds because it holds the bytes

**Digest and type on failure.** When a parse fails before recording a digest or a
content type, FetchAndParse has nothing to report. ParseBytes has the bytes, so it
computes `origin.sha256` itself (always lowercase hex SHA-256) and detects the type
from magic bytes and the resource name. For gzip it looks inside the stream, so a
gzipped WARC is `application/warc+gz` with or without a name. That uses tika-core's
`GZipSpecializationDetector`, which this change limits to inflating 64 bytes of a
1 KiB prefix. Container detection is skipped, because this runs in the server JVM,
not in a worker. Whatever the parse did record always wins.

**Truncation.** A PDF cut off before its trailer parses "successfully": PDFBox
rebuilds it without an exception and the document info is lost. Tika cannot see that;
the crawler that cut the bytes can. With `truncated=true`, a `STATUS_SUCCESS` becomes
`STATUS_PARTIAL` and every status gets an error saying the content was truncated.
`pipes_status` keeps the raw value. Without the flag nothing changes.

## Streaming embedded documents

`FetchAndParseStream` and `ParseBytesStream` ask the forked worker to hand on each
embedded document as it finishes, instead of collecting them all and returning one
list at the end. Neither the worker nor the server ever holds the whole list.

- In the worker, the recursive parse puts each finished document in a queue of 16,
  after the metadata filter has run on it. The worker's connection thread writes them
  to the server as they come, ahead of the final result, which then holds only the
  container. When the queue is full the parse waits; each document taken counts as
  progress for the pipes timeouts.
- In the server, each document is sent to the client as it arrives, at the pace the
  client reads: before each one the server waits until gRPC has room to send. While
  it waits it reads nothing more from the worker, so a slow client slows the parse
  down instead of filling memory.
- A client that reads nothing for `streamStallTimeoutMillis` (60 s by default) gets
  `RESOURCE_EXHAUSTED`, and the parse finishes without sending anything more. Keep it
  below the pipes `progressTimeoutMillis` (120 s by default).
- A client that cancels stops the call as in FetchAndParse: the parse finishes and the
  rest is dropped, unless `cancelRunningParse` is set.
- A parse that fails after some embedded documents were sent still ends with its
  `Document`: `STATUS_PARTIAL` or `STATUS_FAILED` with the error, after the documents
  that made it. A call that fails outright ends with the gRPC error and no `Document`.

Only recursive parses (`RMETA`, the default) stream. Each streamed document has the
same fields as in the unary reply. `tk:final-embedded-resource-path` is written from
the names known when the document ends, so it is left out for a document inside a
nameless document that has not ended yet.

Measured on a generated crawl of 40,000 pages (35 MB as `.warc.gz`, 103 MB
uncompressed) through FastWARC, with the server at `-Xmx96m` and the worker at
`-Xmx256m`: the first page reached the client after 0.3 to 2.8 s, all 40,000 by 12 to
20 s, and the server's heap after GC stayed near 36 MB. The unary `FetchAndParse` of
the same file ran the 256 MB worker out of memory, and an earlier ParseBytesStream,
which collected the chunks in memory, ran the 96 MB server out of memory on the
uncompressed upload. The ParseBytesStream described here, at the same `-Xmx96m`,
returned the first page after 0.5 s and all 40,000 by 14 s, and an strace of the server,
the worker and FastWARC saw no file written.

## Not covered

A cancelled call lets the running parse finish and drops the result, the same as
FetchAndParse. Stopping the parse inside the worker without restarting the JVM needs
a PipesClient change and is not part of this work.

## Testing

```bash
mvn clean verify -pl tika-grpc-api,tika-grpc-mapper,tika-grpc
```

The tests cover parity with FetchAndParse on the same file, the inline and spooled
paths, the size and concurrency limits, cancel, the fallback digest and type
(including `.warc.gz`), truncation, and the reserved fetcher id.
`TikaGrpcV2StreamingTest` runs the streaming RPCs over a real HTTP/2 connection on a
generated 3,000-record WARC: the first record arrives while the parse still holds its
worker, the stream matches the unary reply, a slow reader gets every record, a client
that stops reading is cut off and the server carries on, a cancel frees the worker,
chunk boundaries inside records, records coming back before the upload ends, a parser
that stops early, a client that stops sending, and the bad stream cases. Its
`parsingWritesNoFiles` watches the server's and the worker's temp directories while it
fetches, uploads and fetches over HTTP with `http-stream-fetcher`, and fails on any file
created there.

It has also been run from a crawler: [tika-demo](https://github.com/dpol1/tika-demo)
runs a StormCrawler 3.7 crawl whose parse bolt sends every fetched body to
ParseBytes. It checks one GET per URL, the client's SHA-256 matching `origin.sha256`,
and Tika's fields reaching the crawl's indexer.
