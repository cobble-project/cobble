package io.cobble;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class SnapshotToolsTest {
    @TempDir Path tempDir;

    @Test
    void missingPointerDoesNotCreateDirectories() {
        Path root = tempDir.resolve("missing");
        assertFalse(
                SnapshotTools.hasCurrentGlobalSnapshot(new Config().addVolume(root.toString())));
        assertFalse(Files.exists(root));

        String openDalPath = root.toUri().toString().replaceFirst("^file:", "fs:");
        assertFalse(SnapshotTools.hasCurrentGlobalSnapshot(new Config().addVolume(openDalPath)));
        assertFalse(Files.exists(root));

        assertFalse(
                SnapshotTools.hasCurrentGlobalSnapshot(new Config().addVolume(tempDir.toString())));
        assertFalse(Files.exists(tempDir.resolve("snapshot")));
    }

    @Test
    void recognizesPlainAndPublishedAtomicPointers() throws Exception {
        Config config = new Config().addVolume(tempDir.toString());
        Path snapshot = Files.createDirectory(tempDir.resolve("snapshot"));
        Path plain = Files.write(snapshot.resolve("CURRENT"), new byte[] {1});
        assertTrue(SnapshotTools.hasCurrentGlobalSnapshot(config));

        Files.delete(plain);
        Path atomic = Files.createDirectory(snapshot.resolve("CURRENT-ATOMIC"));
        Files.write(atomic.resolve("00000000000000000001.data"), new byte[] {1});
        assertFalse(SnapshotTools.hasCurrentGlobalSnapshot(config));

        Files.createFile(atomic.resolve("00000000000000000001.complete-1-a505df1b"));
        assertTrue(SnapshotTools.hasCurrentGlobalSnapshot(config));
        assertFalse(Files.exists(plain));
    }
}
