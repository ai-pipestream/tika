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

# tika-grpc-parser-fastwarc

Parses WARC files with [fastwarc-grpc](https://github.com/chatnoir-eu/chatnoir-resiliparse/tree/develop/fastwarc-grpc)
2.1.0. The archive is streamed to `WarcService.ParseWarc`; each response and resource
record becomes an embedded document that Tika parses by its own type. Record keys are
the ones Tika's `WARCParser` writes, plus typed `fastwarc:` keys.

Build with `mvn clean install -Pfastwarc-parser -pl tika-grpc-parser,tika-grpc-parser-fastwarc`.
`FastWarcParserLiveTest` compares the result with Tika's `WARCParser` and runs only
when a server listens on `localhost:50060`.

Put this jar and `tika-grpc-parser` in the `tika.extras.dir` directory, set
`FASTWARC_GRPC_TARGET` if the server is elsewhere, and set
`metadata-list.typedValues` to get the `fastwarc:` keys typed. The protos in
`src/main/proto` are copied unchanged from fastwarc-grpc.

Through tika-grpc's `FetchAndParseStream` or `ParseBytesStream`, each record reaches
the client as soon as it is parsed, while the rest of the archive is still on its
way. One record's payload is held at a time, up to `maxPayloadBytes()` (64 MiB);
override it in a subclass to change the cut.

Walkthrough: `docs/modules/ROOT/pages/using-tika/grpc/grpc-parsers.adoc`.
