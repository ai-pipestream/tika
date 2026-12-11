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

# tika-grpc examples

Small, runnable clients for the experimental `TikaV2Service`. Each one is a `main` you
can run against a tika-grpc server, and `ExamplesTest` runs every one of them against a
real server with a forked worker in each build, so they keep working as the service
changes.

A v2 client needs only `tika-grpc-api` (the protos and stubs) and a gRPC transport such
as `grpc-netty-shaded`. It does not need Tika on its class path.

| Example | Shows |
|---|---|
| `FetchAndParseExample` | One unary call with a deadline; reading the typed Document |
| `BidiStreamingExample` | Many documents over one stream; a failed document does not end it |
| `ParseBytesExample` | Sending bytes the client holds, with no fetcher; what a crawler sends for a page it cut at its size limit |
| `RetryingClientExample` with `RetryPolicy` | Which answers to retry: a busy or down server yes, a wrong request or a broken document no |
| `Documents` | Helpers for reading `extra` by key and type, an external parser's slot and children, and a printable summary |
| `adapter.OutlineServer`, `adapter.OutlineAdapter` | Server side: a toy external parser and the adapter that folds its reply into Tika's Document |

## Run them

Start a server with a file-system fetcher named `docs`:

```json
{
  "metadata-list": { "typedValues": true },
  "fetchers": {
    "docs": { "file-system-fetcher": { "basePath": "<docs-dir>" } }
  },
  "plugin-roots": "<plugins-dir>"
}
```

```bash
java -jar tika-grpc.jar -c tika-config.json -p 50052
```

Then, after `./mvnw install -Pfast -pl tika-grpc-api -am` once, from this module:

```bash
../mvnw -q compile exec:java -Dexec.mainClass=org.apache.tika.grpc.examples.FetchAndParseExample \
  -Dexec.args="localhost:50052 docs report.html"
```

`ParseBytesExample` needs no fetcher; it sends the file's bytes:

```bash
../mvnw -q compile exec:java -Dexec.mainClass=org.apache.tika.grpc.examples.ParseBytesExample \
  -Dexec.args="localhost:50052 /path/to/report.html https://example.com/report.html"
```

`FetchAndParseExample` prints something like:

```
id:           report.html
status:       STATUS_SUCCESS (pipes PARSE_SUCCESS)
content type: text/html; charset=UTF-8
parser:       org.apache.tika.parser.html.JSoupParser
title:        Quarterly Report
authors:      Jane Doe
extra:        14 keys
  tk:embedded-depth (integers) = [0]
  ...
```

## What the answers mean

A fact about the server is a gRPC status; a fact about the document is in the Document.

| Answer | Meaning | What `RetryPolicy` does |
|---|---|---|
| `RESOURCE_EXHAUSTED` with a `google.rpc.RetryInfo` | the server is busy or short of a resource: every worker stayed busy for `pipes.maxWaitForClientMillis`; from ParseBytes also every `grpc.parseBytesMaxConcurrent` place taken, or no room to stage the bytes | retry, no sooner than the RetryInfo delay |
| `RESOURCE_EXHAUSTED` without one | the request is over a limit, such as ParseBytes content over `grpc.parseBytesMaxContentBytes`, or gRPC's own inbound message limit | give up; it will fail again |
| `UNAVAILABLE` | the pipes runtime or a fetcher could not start, or the server is stopping | retry with backoff |
| `DEADLINE_EXCEEDED` | the client stopped waiting | retry, with a longer deadline |
| `NOT_FOUND`, `INVALID_ARGUMENT`, `PERMISSION_DENIED` | the request is wrong | give up |
| Document `STATUS_SUCCESS` | parsed | accept |
| Document `STATUS_PARTIAL` | parsed, something lost; `status.errors` says what | accept |
| Document `STATUS_FAILED` | this document could not be fetched or parsed | give up; the same bytes will fail again |

`metadata-list.typedValues` lets the worker report the types of keys that only a parser
module declares (`csv:num-rows`, say). Without it those keys arrive as strings.

Replies can be larger than gRPC's 4 MiB default for what a client accepts, since a
Document carries every metadata key; `Channels.plaintext` raises the limit to 64 MiB.

ParseBytes returns the same Document as FetchAndParse for the same bytes (`ExamplesTest`
checks it). It adds what only the caller knows to `origin`: the URIs it sent, the size,
the SHA-256 of the bytes, and `truncated`. A truncated body that still parses comes back
`STATUS_PARTIAL`, because a parser can recover cut bytes and silently lose what was
stored past the cut, such as a PDF's document info.

## An external parser adapter

`org.apache.tika.grpc.examples.adapter` is the smallest complete adapter: a gRPC
service that splits plain text into sections at `# ` lines (`OutlineServer`, standing
in for a parser written in another language), its protos in `src/main/proto`, and
`OutlineAdapter`, listed in
`META-INF/services/org.apache.tika.grpc.adapter.ExternalParserAdapter`. Unlike the
clients above, the adapter runs inside the tika-grpc server, which provides
`tika-grpc-adapter-api`.

```json
"grpc": {
  "externalParsers": [
    { "producerId": "outline", "target": "localhost:50070", "plaintext": true,
      "options": { "maxSections": 100 } }
  ]
}
```

A ParseBytes call for a text file then returns Tika's Document with:

- one `extensions` slot, `outline`, that says whether the parser ran to the end
  (`STATUS_OK`), stopped early (`STATUS_PARTIAL`, kept what it read) or failed
  (`STATUS_FAILED`, nothing added);
- one `embedded` child per section, `/section-1`, `/section-2`..., titled by heading;
- `outline:words` and, when the parser read to the end, `outline:sections` in
  `extra`, as integers because the adapter declares them as integer `Property`s.

Tika's own fields and status are never changed by an adapter, and a parser that is
down costs only its slot. `Documents.childrenComplete` is the check a consumer makes
before it treats the child list as the whole container. `ExternalParserExampleTest`
runs all of this against a real server.
