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
package ai.pipestream.tika.fastwarc;

import static java.nio.file.StandardWatchEventKinds.ENTRY_CREATE;
import static java.nio.file.StandardWatchEventKinds.ENTRY_DELETE;
import static java.nio.file.StandardWatchEventKinds.ENTRY_MODIFY;

import java.io.IOException;
import java.nio.file.FileSystems;
import java.nio.file.FileVisitResult;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.SimpleFileVisitor;
import java.nio.file.WatchEvent;
import java.nio.file.WatchKey;
import java.nio.file.WatchService;
import java.nio.file.attribute.BasicFileAttributes;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import org.junit.jupiter.api.Assumptions;

/**
 * Records every file made, changed or deleted under some directory trees, including one
 * made and deleted at once. Directories made while watching show up as one change.
 */
final class FileActivity implements AutoCloseable {

    private final WatchService watch;
    private final Map<WatchKey, Path> dirs = new HashMap<>();

    private FileActivity(WatchService watch) {
        this.watch = watch;
    }

    /**
     * Starts watching. Aborts the calling test where the platform's WatchService cannot
     * see a file that is made and deleted at once (the JDK polls on macOS).
     */
    static FileActivity watch(Path... roots) throws IOException, InterruptedException {
        FileActivity activity = new FileActivity(FileSystems.getDefault().newWatchService());
        for (Path root : roots) {
            activity.register(root);
        }
        Path probe = Files.createTempFile(roots[0], "file-activity-probe", ".tmp");
        Files.delete(probe);
        List<String> seen = activity.changes(TimeUnit.SECONDS.toMillis(10), probe);
        if (seen.stream().noneMatch(c -> c.endsWith(probe.toString()))) {
            activity.close();
            Assumptions.abort(
                    "this platform's WatchService does not report a file made and deleted at once");
        }
        return activity;
    }

    /** What changed since the last call, waiting {@code quietMillis} for late events. */
    List<String> changes(long quietMillis) throws InterruptedException {
        return changes(quietMillis, null);
    }

    private List<String> changes(long quietMillis, Path until) throws InterruptedException {
        List<String> changes = new ArrayList<>();
        WatchKey key;
        while ((key = watch.poll(quietMillis, TimeUnit.MILLISECONDS)) != null) {
            Path dir = dirs.get(key);
            for (WatchEvent<?> event : key.pollEvents()) {
                Path file = event.context() instanceof Path p ? dir.resolve(p) : dir;
                changes.add(event.kind().name() + " " + file);
            }
            key.reset();
            if (until != null && changes.stream().anyMatch(c -> c.endsWith(until.toString()))) {
                // the probe's own events, not counted
                changes(200, null);
                return changes;
            }
        }
        return changes;
    }

    private void register(Path root) throws IOException {
        Files.walkFileTree(root, new SimpleFileVisitor<>() {
            @Override
            public FileVisitResult preVisitDirectory(Path dir, BasicFileAttributes attrs) {
                try {
                    dirs.put(dir.register(watch, ENTRY_CREATE, ENTRY_MODIFY, ENTRY_DELETE), dir);
                } catch (IOException e) {
                    // deleted while walking
                }
                return FileVisitResult.CONTINUE;
            }

            @Override
            public FileVisitResult visitFileFailed(Path file, IOException e) {
                return FileVisitResult.CONTINUE;
            }
        });
    }

    @Override
    public void close() throws IOException {
        watch.close();
    }
}
