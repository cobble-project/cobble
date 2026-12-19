package io.cobble;

import io.cobble.structured.ListConfig;
import io.cobble.structured.ListRetainMode;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.DataInputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class DirectBatchTest {
    @TempDir Path root;

    private Config config() {
        return new Config().addVolume(root.toString()).numColumns(2).totalBuckets(2);
    }

    @Test
    void rawBatchReusesBuffersAndPreservesMergeOrder() {
        try (Db db = Db.open(config());
                WriteOptions options = new WriteOptions()) {
            DirectWriteBatch batch = new DirectWriteBatch(1);
            db.putDirectBatchWithOptions(1, 1, batch, null);
            db.mergeDirectBatchWithOptions(1, 1, batch, null);
            byte[] key = bytes("key");
            db.put(1, key, 0, bytes("untouched"));
            batch.put(key, bytes("first"));
            batch.put(key, bytes("last"));
            db.putDirectBatchWithOptions(1, 1, batch, options);
            assertArrayEquals(bytes("last"), db.get(1, key, 1));
            batch.clear();
            ByteBuffer k = ByteBuffer.allocateDirect(8).put(key);
            ByteBuffer v = ByteBuffer.allocateDirect(8).put(bytes("-1"));
            batch.put(k, 3, v, 2);
            batch.put(bytes("other"), bytes("a"));
            batch.put(key, bytes("-2"));
            db.mergeDirectBatchWithOptions(1, 1, batch, null);
            assertEquals(3, batch.size());
            assertEquals(3, k.position());
            assertEquals(2, v.position());
            assertArrayEquals(bytes("last-1-2"), db.get(1, key, 1));
            assertArrayEquals(bytes("a"), db.get(1, bytes("other"), 1));
            assertArrayEquals(bytes("untouched"), db.get(1, key, 0));
        }
    }

    @Test
    void rawStreamingChunksPreserveOrderedMissingAndEmptyResults() throws IOException {
        byte[] key = bytes("spans-multiple-chunks");
        try (Db db = Db.open(config());
                ReadOptions read = ReadOptions.forColumn(1);
                WriteOptions write = new WriteOptions()) {
            try (StreamingWriteBatch puts = db.streamingWriteBatch(1, 1, null, 4)) {
                append(puts, key, bytes("large-value"));
                append(puts, bytes("empty"), new byte[0]);
            }
            try (StreamingWriteBatch merges = db.streamingMergeBatch(1, 1, write, 3)) {
                append(merges, key, bytes("-suffix"));
            }
            try (StreamingMultiGet gets = db.streamingMultiGet(read, 3)) {
                gets.keyOutput().write(key);
                gets.finishKey(0);
                gets.keyOutput().write(key);
                gets.finishKey(1);
                gets.keyOutput().write(bytes("empty"));
                gets.finishKey(1);
                try (StreamingMultiGetResult rows = gets.execute()) {
                    assertThrows(IllegalStateException.class, gets::execute);
                    assertNull(rows.nextValue());
                    byte[] actual = new byte[bytes("large-value-suffix").length];
                    rows.nextValue().readFully(actual);
                    assertArrayEquals(bytes("large-value-suffix"), actual);
                    assertEquals(-1, rows.nextValue().read());
                    assertFalse(rows.hasNext());
                }
                gets.keyOutput().write(key);
                gets.finishKey(1);
                try (StreamingMultiGetResult rows = gets.execute()) {
                    DataInputStream value = rows.nextValue();
                    assertEquals(6L, value.skip(6));
                    assertEquals('v', value.read());
                    rows.skipRemainingValue();
                    assertEquals(-1, value.read());
                }
            }
        }
    }

    @Test
    void structuredDirectAndStreamingMergesRespectColumnTypeAndFamily() throws IOException {
        try (io.cobble.structured.Db db = io.cobble.structured.Db.open(config());
                io.cobble.structured.WriteOptions options =
                        io.cobble.structured.WriteOptions.withColumnFamily("custom")) {
            db.updateSchema()
                    .addBytesColumn("custom", 0)
                    .addListColumn("custom", 1, ListConfig.of(4, ListRetainMode.LAST))
                    .commit();
            io.cobble.structured.DirectWriteBatch batch =
                    new io.cobble.structured.DirectWriteBatch(8);
            byte[] key = bytes("x");
            batch.put(key, bytes("a"));
            batch.put(key, bytes("b"));
            db.mergeDirectBatchWithOptions(0, 0, batch, options);
            assertThrows(
                    IllegalStateException.class,
                    () -> db.mergeDirectBatchWithOptions(0, 1, batch, options));
            try (io.cobble.structured.StreamingWriteBatch merges =
                    db.streamingMergeBatch(0, 0, options, 3)) {
                for (String suffix : new String[] {"c", "defghi"}) {
                    merges.output().write(key);
                    merges.finishKey();
                    merges.output().write(bytes(suffix));
                    merges.finishElement();
                }
            }
            assertArrayEquals(bytes("abcdefghi"), db.get(0, key, "custom").getBytes(0));
            assertNull(db.get(0, key));
        }
    }

    @Test
    void rawScanMixesSingleAndBatchAcrossOverflow() {
        try (Db db = Db.open(config())) {
            byte[] large = new byte[128 * 1024];
            large[large.length - 1] = 42;
            for (int i = 1; i <= 4; i++) {
                db.put(1, new byte[] {(byte) i}, 0, i == 3 ? large : new byte[] {(byte) i});
            }
            try (DirectScanCursor cursor = db.scanDirectWithOptions(1, null, null, null)) {
                assertThrows(IllegalArgumentException.class, () -> cursor.nextBatch(0));
                assertEquals(1, cursor.nextEntry().getKey().get());
                DirectScanBatch batch = cursor.nextBatch(2);
                assertEquals(2, batch.size());
                assertEquals(2, batch.get(0).getKey().get());
                assertEquals(1, batch.get(1).getBucket());
                assertEquals(3, batch.get(1).getKey().get());
                assertEquals(ByteBuffer.wrap(large), batch.get(1).columnsView().get(0));
                assertThrows(IndexOutOfBoundsException.class, () -> batch.get(2));
                assertEquals(
                        4, cursor.nextBatch(Integer.MAX_VALUE).iterator().next().getKey().get());
                assertTrue(cursor.nextBatch(8).isEmpty());
                assertNull(cursor.nextEntry());
            }
        }
    }

    @Test
    void failedFlushIsNotRetriedOnClose() throws IOException {
        try (Db db = Db.open(config());
                StreamingWriteBatch merges = db.streamingMergeBatch(0, 2, null, 64)) {
            append(merges, bytes("key"), bytes("operand"));
            assertThrows(IllegalStateException.class, merges::flush);
            // The invalid column would fail a second time if close tried to replay the batch.
        }
    }

    @Test
    void overflowResultRemainsOwnedDuringNestedReads() throws IOException {
        try (Db db = Db.open(config());
                ReadOptions options = ReadOptions.forColumn(0);
                StreamingMultiGet outer = db.streamingMultiGet(options, 2);
                StreamingMultiGet inner = db.streamingMultiGet(options, 2)) {
            byte[] first = bytes("first-key");
            byte[] second = bytes("second-key");
            db.put(0, first, 0, bytes("first-value"));
            db.put(0, second, 0, bytes("other-value"));
            outer.keyOutput().write(first);
            outer.finishKey(0);
            try (StreamingMultiGetResult result = outer.execute()) {
                inner.keyOutput().write(second);
                inner.finishKey(0);
                try (StreamingMultiGetResult nested = inner.execute()) {
                    assertEquals('o', nested.nextValue().read());
                }
                assertEquals('f', result.nextValue().read());
            }
        }
    }

    @Test
    void structuredScanAcceptsHeapBoundsForDirectBatchResults() {
        try (io.cobble.structured.Db db = io.cobble.structured.Db.open(config())) {
            for (String key : new String[] {"a", "b", "c"}) {
                db.put(0, bytes(key), 0, bytes("value"));
            }
            try (io.cobble.structured.DirectScanCursor cursor =
                    db.scanDirectWithOptions(0, bytes("b"), bytes("c"), null)) {
                io.cobble.structured.DirectScanBatch batch = cursor.nextBatch(8);
                assertEquals(1, batch.size());
                assertEquals(ByteBuffer.wrap(bytes("b")), batch.get(0).getKey());
                assertNull(cursor.nextRow());
            }
        }
    }

    private static void append(StreamingWriteBatch batch, byte[] key, byte[] value)
            throws IOException {
        batch.output().write(key);
        batch.finishKey();
        batch.output().write(value);
        batch.finishElement();
    }

    private static byte[] bytes(String value) {
        return value.getBytes(StandardCharsets.UTF_8);
    }
}
