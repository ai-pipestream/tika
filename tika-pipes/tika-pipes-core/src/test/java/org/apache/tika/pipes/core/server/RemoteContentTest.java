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

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;

import org.junit.jupiter.api.Test;

import org.apache.tika.pipes.core.PipesConfig;
import org.apache.tika.pipes.core.protocol.PipesMessage;
import org.apache.tika.pipes.core.protocol.PipesMessageType;

/** The worker side of streamed request bytes: asking, taking answers in, and reading. */
class RemoteContentTest {

    private static final int MAX_PAYLOAD = 1024 * 1024;

    @Test
    void asksForAWindowOfPiecesAndReadsTheAnswersInOrder() throws Exception {
        ByteArrayOutputStream toParent = new ByteArrayOutputStream();
        ServerProtocolIO io = io(frames(
                PipesMessage.contentChunk(bytes("hello "), 6),
                PipesMessage.contentChunk(bytes("world"), 5),
                PipesMessage.contentEnd()), toParent);
        RemoteContent content = io.startContent(null);

        // every answer is already here, the end too, so there is nothing left to pump
        assertFalse(io.pumpContent());
        List<PipesMessage> asked = read(toParent);
        assertEquals(PipesConfig.DEFAULT_STREAMED_BYTES_WINDOW_BYTES / RemoteContent.CHUNK_BYTES,
                asked.size());
        for (PipesMessage m : asked) {
            assertEquals(PipesMessageType.CONTENT_REQUEST, m.type());
            assertEquals(RemoteContent.CHUNK_BYTES, m.requestedBytes());
        }
        assertEquals("hello world", new String(content.readAllBytes(), StandardCharsets.UTF_8));
        // after the end nothing more is asked for
        toParent.reset();
        assertFalse(io.pumpContent());
        assertEquals(0, toParent.size());
    }

    /** The loop that asks takes a millisecond or two per turn, so a turn has to ask for enough. */
    @Test
    void oneTurnAsksForMegabytesEvenInSmallPieces() throws Exception {
        ByteArrayOutputStream toParent = new ByteArrayOutputStream();
        ServerProtocolIO io = io(frames(), toParent);
        io.startContent(null);

        io.pumpContent();

        int smallPiece = 64 * 1024;
        assertTrue(read(toParent).size() * smallPiece >= 2 * 1024 * 1024);
    }

    /** The window is set in bytes and asked for in whole pieces, at least one. */
    @Test
    void theWindowSettingSetsHowManyPiecesAreAskedFor() throws Exception {
        int[][] bytesAndPieces = {
                {1024 * 1024, 4},
                {1024 * 1024 + RemoteContent.CHUNK_BYTES / 2, 4},
                {1, 1},
                {64 * 1024 * 1024, 256}};
        for (int[] c : bytesAndPieces) {
            ByteArrayOutputStream toParent = new ByteArrayOutputStream();
            ServerProtocolIO io = io(frames(), toParent);
            io.setStreamedBytesWindowBytes(c[0]);
            io.startContent(null);

            io.pumpContent();

            assertEquals(c[1], read(toParent).size(), c[0] + " bytes");
        }
    }

    @Test
    void aFailedSourceFailsTheReadWithItsReason() throws Exception {
        ServerProtocolIO io = io(frames(
                PipesMessage.contentChunk(bytes("abc"), 3),
                PipesMessage.contentError("connection reset")), new ByteArrayOutputStream());
        RemoteContent content = io.startContent(null);
        io.pumpContent();

        assertEquals('a', content.read());
        byte[] rest = new byte[8];
        assertEquals(2, content.read(rest));
        IOException e = assertThrows(IOException.class, content::read);
        assertTrue(e.getMessage().contains("connection reset"), e.getMessage());
        // and keeps failing
        assertThrows(IOException.class, content::read);
    }

    @Test
    void anAckWaitsBehindAnswersAlreadyOnTheWay() throws Exception {
        ServerProtocolIO io = io(frames(
                PipesMessage.contentChunk(bytes("late"), 4),
                PipesMessage.ack()), new ByteArrayOutputStream());
        RemoteContent content = io.startContent(null);
        content.asked();

        io.awaitAck();
        assertEquals("late", new String(content.readNBytes(4), StandardCharsets.UTF_8));
        assertFalse(content.waiting());
    }

    @Test
    void endingTheRequestFailsAParseStillReading() throws Exception {
        ServerProtocolIO io = io(frames(), new ByteArrayOutputStream());
        RemoteContent content = io.startContent(null);
        io.endContent();

        IOException e = assertThrows(IOException.class, content::read);
        assertTrue(e.getMessage().contains("ended before its bytes were read"), e.getMessage());
        assertFalse(io.pumpContent());
    }

    @Test
    void anotherFrameWhileBytesAreComingIsAProtocolError() throws Exception {
        ServerProtocolIO io = io(frames(PipesMessage.ack()), new ByteArrayOutputStream());
        io.startContent(null);

        IOException e = assertThrows(IOException.class, io::pumpContent);
        assertTrue(e.getMessage().contains("ACK"), e.getMessage());
    }

    @Test
    void aClosedStreamAsksForNothingMore() throws Exception {
        ByteArrayOutputStream toParent = new ByteArrayOutputStream();
        ServerProtocolIO io = io(frames(), toParent);
        RemoteContent content = io.startContent(null);
        content.close();

        assertFalse(io.pumpContent());
        assertEquals(0, toParent.size());
        assertEquals(-1, content.read());
    }

    @Test
    void aRequestCarriesItsSize() throws Exception {
        assertEquals(12345, PipesMessage.contentRequest(12345).requestedBytes());
        assertThrows(IOException.class, () -> PipesMessage.contentEnd().requestedBytes());
        byte[] buffer = bytes("abcdef");
        assertArrayEquals(bytes("abc"), PipesMessage.contentChunk(buffer, 3).payload());
        assertTrue(PipesMessageType.CONTENT_ERROR.isContentReply());
        assertFalse(PipesMessageType.CONTENT_REQUEST.isContentReply());
    }

    private static ServerProtocolIO io(byte[] fromParent, ByteArrayOutputStream toParent) {
        return new ServerProtocolIO(new DataInputStream(new ByteArrayInputStream(fromParent)),
                new DataOutputStream(toParent), MAX_PAYLOAD);
    }

    private static byte[] frames(PipesMessage... messages) throws IOException {
        ByteArrayOutputStream bos = new ByteArrayOutputStream();
        DataOutputStream out = new DataOutputStream(bos);
        for (PipesMessage m : messages) {
            m.write(out);
        }
        out.flush();
        return bos.toByteArray();
    }

    private static List<PipesMessage> read(ByteArrayOutputStream written) throws IOException {
        DataInputStream in = new DataInputStream(new ByteArrayInputStream(written.toByteArray()));
        List<PipesMessage> messages = new ArrayList<>();
        while (in.available() > 0) {
            messages.add(PipesMessage.read(in));
        }
        return messages;
    }

    private static byte[] bytes(String s) {
        return s.getBytes(StandardCharsets.UTF_8);
    }
}
