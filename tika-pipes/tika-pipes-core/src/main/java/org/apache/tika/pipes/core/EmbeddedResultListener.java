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
package org.apache.tika.pipes.core;

import org.apache.tika.metadata.Metadata;

/**
 * Receives each embedded document as the forked worker finishes it, instead of all of them
 * at the end in the result's metadata list.
 * <p>
 * Set it on the tuple's {@link org.apache.tika.parser.ParseContext}. The worker then sends
 * every embedded document on its own, after the metadata filter has run on it, in the order
 * the recursive parse finished them; the result's metadata list holds only the container
 * document. A worker that parses recursively ({@code RMETA}) streams; other parse modes return
 * the whole list as usual.
 * <p>
 * Called on the thread that runs the tuple, in order. While it runs, the worker's next
 * documents wait in a small queue and the parse stops when the queue is full, so a slow
 * listener slows the parse down. A listener that stops for longer than the progress timeout
 * ends the parse with a timeout. Not sent to the worker; it stays in this JVM.
 *
 * @since Apache Tika 4.4
 */
@FunctionalInterface
public interface EmbeddedResultListener {

    /**
     * One embedded document, with its content if the content handler kept any.
     *
     * @throws InterruptedException when the thread is interrupted while waiting for room
     */
    void onEmbedded(Metadata embedded) throws InterruptedException;
}
