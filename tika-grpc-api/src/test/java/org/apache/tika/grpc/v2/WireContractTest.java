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
package org.apache.tika.grpc.v2;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.List;

import org.junit.jupiter.api.Test;

/**
 * Pins the v2 wire contract to {@code wire-contract.txt}, so a change to the protos is
 * deliberate and reviewed as a diff, and fails on a change that breaks clients built against
 * the committed contract, the check {@code buf breaking} runs in CI, here in every Maven build.
 * <p>
 * To change the contract on purpose: make the change, run this test, and copy
 * {@code target/wire-contract.txt} over
 * {@code src/test/resources/org/apache/tika/grpc/v2/wire-contract.txt}. A breaking change also
 * fails {@link #changesDoNotBreakExistingClients()} and needs a new package version instead.
 */
class WireContractTest {

    private static final String BASELINE = "wire-contract.txt";

    private static WireContract current() {
        return WireContract.of(Document.getDescriptor().getFile(), TikaV2Proto.getDescriptor());
    }

    private static String baselineText() throws IOException {
        try (InputStream in = WireContractTest.class.getResourceAsStream(BASELINE)) {
            return new String(in.readAllBytes(), StandardCharsets.UTF_8);
        }
    }

    private static WireContract baseline() throws IOException {
        return WireContract.parse(baselineText());
    }

    /** The baseline's leading comment block, so the written file can be copied over as is. */
    private static String header(String text) {
        StringBuilder header = new StringBuilder();
        for (String line : text.split("\n", -1)) {
            if (!line.startsWith("#")) {
                break;
            }
            header.append(line).append('\n');
        }
        return header.toString();
    }

    @Test
    void changesDoNotBreakExistingClients() throws IOException {
        List<String> breaking = current().breakingChangesFrom(baseline());
        assertTrue(breaking.isEmpty(), "breaking wire changes:\n  "
                + String.join("\n  ", breaking));
    }

    @Test
    void contractMatchesTheCommittedBaseline() throws IOException {
        String rendered = current().render();
        Path written = Paths.get("target", BASELINE);
        Files.createDirectories(written.getParent());
        Files.writeString(written, header(baselineText()) + rendered, StandardCharsets.UTF_8);
        assertEquals(baseline().render(), rendered, "the v2 wire contract changed. If that is "
                + "deliberate, copy " + written.toAbsolutePath() + " over src/test/resources/"
                + "org/apache/tika/grpc/v2/" + BASELINE);
    }

    /** The check itself: each kind of breaking change is caught, an addition is not. */
    @Test
    void breakingChangesAreDetected() {
        WireContract base = WireContract.parse("""
                message pkg.M
                  field 1 a string
                  field 2 b repeated int64
                  reserved 3
                  reserved-name old
                enum pkg.E
                  value 0 E_UNSPECIFIED
                  value 1 E_ONE
                service pkg.S
                  rpc Do pkg.M -> stream pkg.M
                """);

        assertEquals(List.of(), WireContract.parse("""
                message pkg.M
                  field 1 a string
                  field 2 b repeated int64
                  field 4 added bool
                  reserved 3
                  reserved-name old
                enum pkg.E
                  value 0 E_UNSPECIFIED
                  value 1 E_ONE
                  value 2 E_TWO
                service pkg.S
                  rpc Do pkg.M -> stream pkg.M
                  rpc More pkg.M -> pkg.M
                message pkg.New
                """).breakingChangesFrom(base));

        List<String> breaking = WireContract.parse("""
                message pkg.M
                  field 1 renamed string
                  field 2 b int64
                  reserved-name old
                enum pkg.E
                  value 0 E_UNSPECIFIED
                  reserved 1
                service pkg.S
                  rpc Do pkg.M -> pkg.M
                """).breakingChangesFrom(base);
        assertEquals(List.of(
                "enum pkg.E: value 1 E_ONE was reserved by number but its name E_ONE was not",
                "message pkg.M: field 1 a string became field 1 renamed string",
                "message pkg.M: field 2 b repeated int64 became field 2 b int64",
                "message pkg.M: reserved 3 is no longer reserved",
                "service pkg.S: rpc Do pkg.M -> stream pkg.M changed or was removed"),
                breaking);
    }
}
