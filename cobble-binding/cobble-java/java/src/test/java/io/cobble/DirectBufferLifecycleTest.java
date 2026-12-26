package io.cobble;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class DirectBufferLifecycleTest {
    @Test
    void pendingResultIsIndependentFromReturnedBuffers(@TempDir Path root) {
        try (Db db =
                Db.open(new Config().addVolume(root.toString()).numColumns(1).totalBuckets(1))) {
            byte[] key = {1};
            db.put(0, key, 0, new byte[8192]);
            ByteBuffer request = Db.packMultiGetKeys(new int[] {0}, new byte[][] {key});
            int firstLength = db.multiGetEncodedDirectWithOptions(request, null);
            assertTrue(firstLength < 0);
            ByteBuffer first = DirectIoUtils.resolveOwnedOverflowBuffer(request, firstLength);
            int secondLength = db.multiGetEncodedDirectWithOptions(request, null);
            assertTrue(secondLength < 0);
            DirectIoUtils.returnOverflowBuffer(first);
            assertSame(request, DirectIoUtils.resolveOwnedOverflowBuffer(request, 0));
            ByteBuffer second = DirectIoUtils.resolveOwnedOverflowBuffer(request, secondLength);
            assertNotSame(first, second);
            assertThrows(
                    IllegalStateException.class,
                    () -> DirectIoUtils.resolveOwnedOverflowBuffer(request, secondLength));
            int thirdLength = db.multiGetEncodedDirectWithOptions(request, null);
            assertSame(first, DirectIoUtils.resolveOwnedOverflowBuffer(request, thirdLength));
            DirectIoUtils.returnOverflowBuffer(second);
            DirectIoUtils.returnOverflowBuffer(first);
        }
    }

    @Test
    void oversizedResultsAreReadableButNotCached(@TempDir Path root) {
        try (Db db =
                Db.open(new Config().addVolume(root.toString()).numColumns(1).totalBuckets(1))) {
            byte[] key = {1};
            byte[] value = new byte[1024 * 1024 + 1];
            value[value.length - 1] = 42;
            db.put(0, key, 0, value);
            ByteBuffer request = Db.packMultiGetKeys(new int[] {0}, new byte[][] {key});
            int length = db.multiGetEncodedDirectWithOptions(request, null);
            assertTrue(-length > value.length);
            ByteBuffer first = DirectIoUtils.resolveOwnedOverflowBuffer(request, length);
            assertEquals(42, first.get(-length - 1));
            DirectIoUtils.returnOverflowBuffer(first);
            int next = db.multiGetEncodedDirectWithOptions(request, null);
            assertEquals(length, next);
            ByteBuffer second = DirectIoUtils.resolveOwnedOverflowBuffer(request, next);
            assertNotSame(first, second);
            DirectIoUtils.returnOverflowBuffer(second);
        }
    }

    @Test
    void mainThreadOverflowDoesNotCrashJvmOnExit(@TempDir Path root) throws Exception {
        // A test worker exits before the VM. The main thread can run TLS destructors after
        // shutdown has started, so the child must return naturally from main().
        Path log = root.resolve("child.log");
        String classpath =
                System.getProperty(
                        "surefire.test.class.path", System.getProperty("java.class.path"));
        ProcessBuilder builder =
                new ProcessBuilder(
                        Paths.get(System.getProperty("java.home"), "bin", "java").toString(),
                        "-Dcobble.native.profile="
                                + System.getProperty("cobble.native.profile", ""),
                        "-cp",
                        classpath,
                        Main.class.getName(),
                        root.toString());
        Process child =
                builder.directory(root.toFile())
                        .redirectErrorStream(true)
                        .redirectOutput(log.toFile())
                        .start();
        try {
            assertTrue(child.waitFor(60, TimeUnit.SECONDS), "overflow child did not exit");
            assertEquals(
                    0,
                    child.exitValue(),
                    new String(Files.readAllBytes(log), StandardCharsets.UTF_8));
        } finally {
            if (child.isAlive()) {
                child.destroyForcibly().waitFor(5, TimeUnit.SECONDS);
            }
        }
    }

    public static final class Main {
        public static void main(String[] args) {
            Config config = new Config().addVolume(args[0]).numColumns(1).totalBuckets(1);
            try (Db db = Db.open(config)) {
                db.streamingMultiGet(null, 1024).close();
                byte[] value = new byte[128 * 1024];
                db.put(0, new byte[] {1}, 0, value);
                try (DirectScanCursor cursor = db.scanDirectWithOptions(0, null, null, null)) {
                    DirectScanBatch batch = cursor.nextBatch(1);
                    assertEquals(1, batch.size());
                    assertEquals(value.length, batch.get(0).columnsView().get(0).remaining());
                }
            }
        }
    }
}
