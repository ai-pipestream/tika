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

# tika-grpc-parser

`GrpcParser<ReqT, RespT>` makes a gRPC service a Tika parser. A plugin jar carries the
service's generated stubs and one class that says which types it takes, which method
to call, how to send a document and how to map each reply into Tika metadata, text and
embedded documents. Listed in `META-INF/services/org.apache.tika.parser.Parser` and
dropped into the `tika.extras.dir` directory, it is picked up like any other parser.

Tika runs the call: unary or streaming in either direction, flow control in both
directions, a per-document deadline, and cancellation when the parse ends early.

How the parts fit together, with diagrams, is in
[tika-grpc/docs/grpc-parser-architecture.md](../tika-grpc/docs/grpc-parser-architecture.md).
The tutorial is `docs/modules/ROOT/pages/using-tika/grpc/grpc-parsers.adoc`, with
`tika-grpc-parser-fastwarc` as the worked example. The tests use a toy
`SectionService` with a unary and a bidi method.
