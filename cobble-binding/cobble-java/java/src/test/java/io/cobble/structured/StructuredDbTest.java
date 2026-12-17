package io.cobble.structured;

import io.cobble.Config;
import io.cobble.DbCoordinator;
import io.cobble.DirectDeleteBatch;
import io.cobble.GlobalSnapshot;
import io.cobble.MetricSample;
import io.cobble.RescaleOptions;
import io.cobble.ShardSnapshot;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.Buffer;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

class StructuredDbTest {

    @Test
    void readonlyLoadTriggerIsExposedOnStructuredDb() throws IOException {
        Path dbDir = Files.createTempDirectory("cobble-structured-readonly-load-db-");
        Config dbConfig = new Config().addVolume(dbDir.toString()).numColumns(1).totalBuckets(1);
        try (Db db = Db.open(dbConfig)) {
            assertEquals(0L, db.loadReadonlyFilesToPrimary());
        }
    }

    @Test
    void forwardsNativeMetricsFromInnerDb() throws IOException {
        Path dataDir = Files.createTempDirectory("cobble-structured-metrics-");
        Config config = new Config().addVolume(dataDir.toString()).numColumns(1).totalBuckets(1);

        try (Db db = Db.open(config)) {
            List<MetricSample> metrics = db.metrics();
            assertFalse(metrics.isEmpty());
            assertNotNull(metrics.get(0).value());
        }
    }

    @Test
    void typedBytesAndListPutGetRoundTrip() throws IOException {
        Path dataDir = Files.createTempDirectory("cobble-structured-typed-");
        Config config = new Config().addVolume(dataDir.toString()).numColumns(1).totalBuckets(1);

        try (Db db = Db.open(config)) {
            db.updateSchema().addListColumn(1, ListConfig.of(100, ListRetainMode.LAST)).commit();
            Schema schema = db.currentSchema();
            assertTrue(schema.getColumnType(0) instanceof Schema.ColumnType.Bytes);
            Schema.ColumnType col1Type = schema.getColumnType(1);
            assertTrue(col1Type instanceof Schema.ColumnType.List);
            ListConfig col1Cfg = ((Schema.ColumnType.List) col1Type).getConfig();
            assertEquals(100, col1Cfg.getMaxElements().intValue());
            assertEquals(ListRetainMode.LAST, col1Cfg.getRetainMode());
            byte[] key = "row-1".getBytes(StandardCharsets.UTF_8);

            // Write bytes to column 0
            db.put(0, key, 0, ColumnValue.ofBytes("hello".getBytes(StandardCharsets.UTF_8)));

            // Write list to column 1
            byte[][] listElements =
                    new byte[][] {
                        "elem-a".getBytes(StandardCharsets.UTF_8),
                        "elem-b".getBytes(StandardCharsets.UTF_8),
                    };
            db.put(0, key, 1, ColumnValue.ofList(listElements));

            // Read back as typed Row
            Row row = db.get(0, key);
            assertNotNull(row);
            assertArrayEquals(key, row.getKey());
            assertEquals(2, row.getColumnCount());

            // Column 0: bytes
            ColumnValue col0 = row.getColumnValue(0);
            assertNotNull(col0);
            assertTrue(col0.isBytes());
            assertFalse(col0.isList());
            assertArrayEquals("hello".getBytes(StandardCharsets.UTF_8), col0.asBytes());
            assertArrayEquals("hello".getBytes(StandardCharsets.UTF_8), row.getBytes(0));

            // Column 1: list
            ColumnValue col1 = row.getColumnValue(1);
            assertNotNull(col1);
            assertTrue(col1.isList());
            assertFalse(col1.isBytes());
            byte[][] list = col1.asList();
            assertEquals(2, list.length);
            assertArrayEquals("elem-a".getBytes(StandardCharsets.UTF_8), list[0]);
            assertArrayEquals("elem-b".getBytes(StandardCharsets.UTF_8), list[1]);
            assertArrayEquals(list, row.getList(1));
        }
    }

    @Test
    void columnFamilyTypedRoundTripAndScan() throws IOException {
        Path dataDir = Files.createTempDirectory("cobble-structured-cf-");
        Config config = new Config().addVolume(dataDir.toString()).numColumns(1).totalBuckets(1);

        try (Db db = Db.open(config)) {
            db.updateSchema()
                    .addListColumn("metrics", 0, ListConfig.of(10, ListRetainMode.LAST))
                    .addBytesColumn("metrics", 1)
                    .commit();
            Schema schema = db.currentSchema();
            assertTrue(schema.columnFamilies().containsKey("default"));
            assertTrue(schema.columnFamilies().containsKey("metrics"));
            assertTrue(schema.getColumnType(1, 0) instanceof Schema.ColumnType.List);
            assertTrue(schema.getColumnType(1, 1) instanceof Schema.ColumnType.Bytes);

            byte[] key = "metrics-row".getBytes(StandardCharsets.UTF_8);
            db.put(
                    0,
                    key,
                    "metrics",
                    0,
                    ColumnValue.ofList(
                            new byte[][] {
                                "a".getBytes(StandardCharsets.UTF_8),
                            }));
            db.put(0, key, "metrics", 1, "m1".getBytes(StandardCharsets.UTF_8));
            db.merge(
                    0,
                    key,
                    "metrics",
                    0,
                    ColumnValue.ofList(
                            new byte[][] {
                                "b".getBytes(StandardCharsets.UTF_8),
                            }));

            Row row = db.get(0, key, "metrics");
            assertNotNull(row);
            assertEquals(2, row.getColumnCount());
            assertArrayEquals("m1".getBytes(StandardCharsets.UTF_8), row.getBytes(1));
            assertArrayEquals(
                    new byte[][] {
                        "a".getBytes(StandardCharsets.UTF_8), "b".getBytes(StandardCharsets.UTF_8),
                    },
                    row.getList(0));

            try (ReadOptions options = ReadOptions.forColumnInFamily("metrics", 0)) {
                Row projected = db.getWithOptions(0, key, options);
                assertNotNull(projected);
                assertEquals(1, projected.getColumnCount());
                assertArrayEquals(
                        new byte[][] {
                            "a".getBytes(StandardCharsets.UTF_8),
                            "b".getBytes(StandardCharsets.UTF_8),
                        },
                        projected.getList(0));
            }

            List<Row> rows = new ArrayList<Row>();
            try (ScanCursor cursor =
                    db.scan(
                            0,
                            "metrics-".getBytes(StandardCharsets.UTF_8),
                            "metrics.~".getBytes(StandardCharsets.UTF_8),
                            "metrics")) {
                for (Row scannedRow : cursor) {
                    rows.add(scannedRow);
                }
            }
            assertEquals(1, rows.size());
            assertArrayEquals("m1".getBytes(StandardCharsets.UTF_8), rows.get(0).getBytes(1));

            db.delete(0, key, "metrics", 1);
            Row deleted = db.get(0, key, "metrics");
            assertNotNull(deleted);
            assertNull(deleted.getColumnValue(1));
        }
    }

    @Test
    void singleDbColumnFamilyTypedRoundTrip() throws IOException {
        Path dataDir = Files.createTempDirectory("cobble-structured-single-cf-");
        Config config = new Config().addVolume(dataDir.toString()).numColumns(1).totalBuckets(1);

        try (SingleDb db = SingleDb.open(config)) {
            db.updateSchema()
                    .addListColumn("metrics", 0, ListConfig.of(10, ListRetainMode.LAST))
                    .addBytesColumn("metrics", 1)
                    .commit();

            byte[] key = "single-cf".getBytes(StandardCharsets.UTF_8);
            try (WriteOptions options = WriteOptions.withColumnFamily("metrics")) {
                db.putWithOptions(
                        0,
                        key,
                        0,
                        ColumnValue.ofList(
                                new byte[][] {
                                    "x".getBytes(StandardCharsets.UTF_8),
                                }),
                        options);
                db.putWithOptions(
                        0,
                        key,
                        1,
                        ColumnValue.ofBytes("y".getBytes(StandardCharsets.UTF_8)),
                        options);
            }

            Row row = db.get(0, key, "metrics");
            assertNotNull(row);
            assertEquals(2, row.getColumnCount());
            assertArrayEquals("y".getBytes(StandardCharsets.UTF_8), row.getBytes(1));
            assertArrayEquals(
                    new byte[][] {
                        "x".getBytes(StandardCharsets.UTF_8),
                    },
                    row.getList(0));

            db.delete(0, key, "metrics", 1);
            Row deleted = db.get(0, key, "metrics");
            assertNotNull(deleted);
            assertNull(deleted.getColumnValue(1));
        }
    }

    @Test
    void structuredPriorityQueueOfferPollAndBatch() throws IOException {
        Path dataDir = Files.createTempDirectory("cobble-structured-priority-queue-");
        Config config = new Config().addVolume(dataDir.toString()).numColumns(1).totalBuckets(1);

        try (Db db = Db.open(config);
                PriorityQueue created = db.newPriorityQueue(" jobs ");
                PriorityQueue queue = db.getPriorityQueue("jobs")) {
            assertEquals("jobs", created.columnFamily());

            queue.offer(
                    0,
                    "k2".getBytes(StandardCharsets.UTF_8),
                    "v2".getBytes(StandardCharsets.UTF_8));
            queue.offer(
                    0,
                    "k1".getBytes(StandardCharsets.UTF_8),
                    "left".getBytes(StandardCharsets.UTF_8));
            queue.offer(
                    0,
                    "k1".getBytes(StandardCharsets.UTF_8),
                    "right".getBytes(StandardCharsets.UTF_8));

            PriorityQueue.Entry first = queue.poll(0);
            assertNotNull(first);
            assertArrayEquals("k1".getBytes(StandardCharsets.UTF_8), first.getKey());
            assertArrayEquals("leftright".getBytes(StandardCharsets.UTF_8), first.getValue());

            List<PriorityQueue.Entry> remaining = queue.pollBatch(0, 10);
            assertEquals(1, remaining.size());
            assertArrayEquals("k2".getBytes(StandardCharsets.UTF_8), remaining.get(0).getKey());
            assertArrayEquals("v2".getBytes(StandardCharsets.UTF_8), remaining.get(0).getValue());

            assertNull(queue.poll(0));
            assertTrue(queue.pollBatch(0, 0).isEmpty());
        }
    }

    @Test
    void structuredSingleDbPriorityQueueRoundTrip() throws IOException {
        Path dataDir = Files.createTempDirectory("cobble-structured-single-priority-queue-");
        Config config = new Config().addVolume(dataDir.toString()).numColumns(1).totalBuckets(1);

        try (SingleDb db = SingleDb.open(config);
                PriorityQueue queue = db.getOrNewPriorityQueue("jobs")) {
            assertEquals("jobs", queue.columnFamily());

            queue.offer(
                    0,
                    "job-2".getBytes(StandardCharsets.UTF_8),
                    "value-2".getBytes(StandardCharsets.UTF_8));
            queue.offer(
                    0,
                    "job-1".getBytes(StandardCharsets.UTF_8),
                    "value-1".getBytes(StandardCharsets.UTF_8));
            queue.delete(0, "job-2".getBytes(StandardCharsets.UTF_8));

            List<PriorityQueue.Entry> batch = queue.pollBatch(0, 10);
            assertEquals(1, batch.size());
            assertArrayEquals("job-1".getBytes(StandardCharsets.UTF_8), batch.get(0).getKey());
            assertArrayEquals("value-1".getBytes(StandardCharsets.UTF_8), batch.get(0).getValue());
            assertNull(queue.poll(0));
        }
    }

    @Test
    void structuredPriorityQueuePeekAndAdvance() throws IOException {
        Path dataDir = Files.createTempDirectory("cobble-structured-priority-queue-peek-");
        Config config = new Config().addVolume(dataDir.toString()).numColumns(1).totalBuckets(1);

        try (Db db = Db.open(config);
                PriorityQueue queue = db.getOrNewPriorityQueue("jobs")) {
            queue.offer(
                    0,
                    "job-2".getBytes(StandardCharsets.UTF_8),
                    "value-2".getBytes(StandardCharsets.UTF_8));
            queue.offer(
                    0,
                    "job-1".getBytes(StandardCharsets.UTF_8),
                    "value-1".getBytes(StandardCharsets.UTF_8));

            PriorityQueue.Entry peeked = queue.peek(0);
            assertNotNull(peeked);
            assertArrayEquals("job-1".getBytes(StandardCharsets.UTF_8), peeked.getKey());
            assertArrayEquals("value-1".getBytes(StandardCharsets.UTF_8), peeked.getValue());

            List<PriorityQueue.Entry> peekBatch = queue.peekBatch(0, 10);
            assertEquals(2, peekBatch.size());
            assertArrayEquals("job-1".getBytes(StandardCharsets.UTF_8), peekBatch.get(0).getKey());
            assertArrayEquals("job-2".getBytes(StandardCharsets.UTF_8), peekBatch.get(1).getKey());
            assertTrue(queue.peekBatch(0, 0).isEmpty());

            queue.advance(0, "job-1".getBytes(StandardCharsets.UTF_8));
            assertArrayEquals("job-1".getBytes(StandardCharsets.UTF_8), queue.cursor(0));

            PriorityQueue.Entry remaining = queue.poll(0);
            assertNotNull(remaining);
            assertArrayEquals("job-2".getBytes(StandardCharsets.UTF_8), remaining.getKey());
            assertArrayEquals("value-2".getBytes(StandardCharsets.UTF_8), remaining.getValue());
            assertNull(queue.poll(0));
        }
    }

    @Test
    void structuredPriorityQueueDirectOfferAndPoll() throws IOException {
        Path dataDir = Files.createTempDirectory("cobble-structured-priority-queue-direct-offer-");
        Config config = new Config().addVolume(dataDir.toString()).numColumns(1).totalBuckets(1);

        try (Db db = Db.open(config);
                PriorityQueue queue = db.getOrNewPriorityQueue("jobs")) {
            byte[] largeValue = largeValueBytes("pq-direct-large", 1, 4096);

            queue.offerDirect(
                    0,
                    directBufferOf("job-2".getBytes(StandardCharsets.UTF_8)),
                    directBufferOf("value-2".getBytes(StandardCharsets.UTF_8)));
            queue.offerDirect(
                    0,
                    directBufferOf("job-1".getBytes(StandardCharsets.UTF_8)),
                    directBufferOf(largeValue));
            queue.offerDirect(
                    0,
                    directBufferOf("job-3".getBytes(StandardCharsets.UTF_8)),
                    directBufferOf("value-3".getBytes(StandardCharsets.UTF_8)));
            queue.delete(0, "job-3".getBytes(StandardCharsets.UTF_8));

            try (DirectPriorityQueueEntry first = queue.pollDirect(0)) {
                assertNotNull(first);
                assertArrayEquals(
                        "job-1".getBytes(StandardCharsets.UTF_8), readDirectBytes(first.getKey()));
                assertArrayEquals(largeValue, readDirectBytes(first.getValue()));
            }

            try (DirectPriorityQueueBatch remaining = queue.pollBatchDirect(0, 10)) {
                assertEquals(1, remaining.size());
                assertArrayEquals(
                        "job-2".getBytes(StandardCharsets.UTF_8),
                        readDirectBytes(remaining.get(0).getKey()));
                assertArrayEquals(
                        "value-2".getBytes(StandardCharsets.UTF_8),
                        readDirectBytes(remaining.get(0).getValue()));
            }

            assertNull(queue.pollDirect(0));
            try (DirectPriorityQueueBatch empty = queue.pollBatchDirect(0)) {
                assertTrue(empty.isEmpty());
            }
        }
    }

    @Test
    void structuredPriorityQueueDirectOverflowViewsRemainStableUntilClosed() throws IOException {
        Path dataDir =
                Files.createTempDirectory("cobble-structured-priority-queue-direct-overflow-");
        Config config = new Config().addVolume(dataDir.toString()).numColumns(1).totalBuckets(1);

        try (Db db = Db.open(config);
                PriorityQueue queue = db.getOrNewPriorityQueue("jobs")) {
            byte[] firstKey = "job-1".getBytes(StandardCharsets.UTF_8);
            byte[] secondKey = "job-2".getBytes(StandardCharsets.UTF_8);
            byte[] firstValue = largeValueBytes("pq-overflow-first", 1, 4096);
            byte[] secondValue = largeValueBytes("pq-overflow-second", 2, 4096);

            queue.offer(0, firstKey, firstValue);
            queue.offer(0, secondKey, secondValue);

            try (DirectPriorityQueueEntry first = queue.peekDirect(0)) {
                queue.advance(0, firstKey);
                try (DirectPriorityQueueEntry second = queue.peekDirect(0)) {
                    assertArrayEquals(secondKey, readDirectBytes(second.getKey()));
                    assertArrayEquals(secondValue, readDirectBytes(second.getValue()));
                    assertArrayEquals(firstKey, readDirectBytes(first.getKey()));
                    assertArrayEquals(firstValue, readDirectBytes(first.getValue()));
                }
            }
        }
    }

    @Test
    void structuredPriorityQueueDirectPeekAndAdvance() throws IOException {
        Path dataDir = Files.createTempDirectory("cobble-structured-priority-queue-direct-peek-");
        Config config = new Config().addVolume(dataDir.toString()).numColumns(1).totalBuckets(1);

        try (SingleDb db = SingleDb.open(config);
                PriorityQueue queue = db.getOrNewPriorityQueue("jobs")) {

            queue.offerDirect(
                    0,
                    directBufferOf("job-2".getBytes(StandardCharsets.UTF_8)),
                    directBufferOf("value-2".getBytes(StandardCharsets.UTF_8)));
            queue.offerDirect(
                    0,
                    directBufferOf("job-1".getBytes(StandardCharsets.UTF_8)),
                    directBufferOf("value-1".getBytes(StandardCharsets.UTF_8)));
            queue.offerDirect(
                    0,
                    directBufferOf("job-3".getBytes(StandardCharsets.UTF_8)),
                    directBufferOf("value-3".getBytes(StandardCharsets.UTF_8)));
            queue.delete(0, "job-3".getBytes(StandardCharsets.UTF_8));

            try (DirectPriorityQueueEntry peeked = queue.peekDirect(0)) {
                assertNotNull(peeked);
                assertArrayEquals(
                        "job-1".getBytes(StandardCharsets.UTF_8), readDirectBytes(peeked.getKey()));
                assertArrayEquals(
                        "value-1".getBytes(StandardCharsets.UTF_8),
                        readDirectBytes(peeked.getValue()));
            }

            try (DirectPriorityQueueBatch batch = queue.peekBatchDirect(0, 10)) {
                assertEquals(2, batch.size());
                assertArrayEquals(
                        "job-1".getBytes(StandardCharsets.UTF_8),
                        readDirectBytes(batch.get(0).getKey()));
                assertArrayEquals(
                        "job-2".getBytes(StandardCharsets.UTF_8),
                        readDirectBytes(batch.get(1).getKey()));
            }

            queue.advance(0, directBufferOf("job-1".getBytes(StandardCharsets.UTF_8)));

            try (DirectPriorityQueueEntry remaining = queue.pollDirect(0)) {
                assertNotNull(remaining);
                assertArrayEquals(
                        "job-2".getBytes(StandardCharsets.UTF_8),
                        readDirectBytes(remaining.getKey()));
                assertArrayEquals(
                        "value-2".getBytes(StandardCharsets.UTF_8),
                        readDirectBytes(remaining.getValue()));
            }

            assertNull(queue.pollDirect(0));
            try (DirectPriorityQueueBatch empty = queue.peekBatchDirect(0)) {
                assertTrue(empty.isEmpty());
            }
        }
    }

    @Test
    void structuredSingleDbPriorityQueueDirectBatchPoll() throws IOException {
        Path dataDir = Files.createTempDirectory("cobble-structured-single-priority-queue-direct-");
        Config config = new Config().addVolume(dataDir.toString()).numColumns(1).totalBuckets(1);

        try (SingleDb db = SingleDb.open(config);
                PriorityQueue queue = db.getOrNewPriorityQueue("jobs")) {

            queue.offerDirect(
                    0,
                    directBufferOf("job-2".getBytes(StandardCharsets.UTF_8)),
                    directBufferOf("value-2".getBytes(StandardCharsets.UTF_8)));
            queue.offerDirect(
                    0,
                    directBufferOf("job-1".getBytes(StandardCharsets.UTF_8)),
                    directBufferOf("value-1".getBytes(StandardCharsets.UTF_8)));

            try (DirectPriorityQueueBatch batch = queue.pollBatchDirect(0, 10)) {
                assertEquals(2, batch.size());
                assertArrayEquals(
                        "job-1".getBytes(StandardCharsets.UTF_8),
                        readDirectBytes(batch.get(0).getKey()));
                assertArrayEquals(
                        "value-1".getBytes(StandardCharsets.UTF_8),
                        readDirectBytes(batch.get(0).getValue()));
                assertArrayEquals(
                        "job-2".getBytes(StandardCharsets.UTF_8),
                        readDirectBytes(batch.get(1).getKey()));
                assertArrayEquals(
                        "value-2".getBytes(StandardCharsets.UTF_8),
                        readDirectBytes(batch.get(1).getValue()));
            }

            assertNull(queue.pollDirect(0));
        }
    }

    @Test
    void listMergeAppendsElements() throws IOException {
        Path dataDir = Files.createTempDirectory("cobble-structured-merge-");
        Config config = new Config().addVolume(dataDir.toString()).numColumns(1).totalBuckets(1);

        try (Db db = Db.open(config)) {
            db.updateSchema().addListColumn(1, ListConfig.of(100, ListRetainMode.LAST)).commit();
            byte[] key = "merge-key".getBytes(StandardCharsets.UTF_8);

            // Initial list put
            db.put(
                    0,
                    key,
                    1,
                    ColumnValue.ofList(
                            new byte[][] {
                                "first".getBytes(StandardCharsets.UTF_8),
                            }));

            // Merge appends
            db.merge(
                    0,
                    key,
                    1,
                    ColumnValue.ofList(
                            new byte[][] {
                                "second".getBytes(StandardCharsets.UTF_8),
                                "third".getBytes(StandardCharsets.UTF_8),
                            }));

            Row row = db.get(0, key);
            assertNotNull(row);
            byte[][] list = row.getList(1);
            assertEquals(3, list.length);
            assertArrayEquals("first".getBytes(StandardCharsets.UTF_8), list[0]);
            assertArrayEquals("second".getBytes(StandardCharsets.UTF_8), list[1]);
            assertArrayEquals("third".getBytes(StandardCharsets.UTF_8), list[2]);
        }
    }

    @Test
    void directDeletesPreserveOtherColumns(@TempDir Path dir) {
        Config config = new Config().addVolume(dir.toString()).numColumns(1).totalBuckets(1);
        try (Db db = Db.open(config);
                WriteOptions options = WriteOptions.withColumnFamily("metrics")) {
            db.updateSchema()
                    .addBytesColumn("metrics", 0)
                    .addListColumn("metrics", 1, ListConfig.defaults())
                    .commit();
            DirectDeleteBatch batch = new DirectDeleteBatch(16);
            for (int i = 0; i < 130; i++) {
                byte[] key = {(byte) i};
                db.put(0, key, 0, key);
                db.putWithOptions(0, key, 0, ColumnValue.ofBytes(key), options);
                db.mergeWithOptions(0, key, 1, ColumnValue.ofList(new byte[][] {key}), options);
                if (i == 0) {
                    db.deleteDirectWithOptions(
                            0, ByteBuffer.allocateDirect(1).put(key), 1, 1, options);
                } else {
                    batch.delete(key);
                }
            }
            db.deleteDirectBatchWithOptions(0, 1, batch, options);
            for (int i = 0; i < 130; i++) {
                byte[] key = {(byte) i};
                Row row = db.get(0, key, "metrics");
                assertNull(row.getColumnValue(1));
                assertArrayEquals(key, row.getBytes(0));
                assertArrayEquals(key, db.get(0, key).getBytes(0));
            }
            db.deleteDirectBatchWithOptions(0, 0, batch, null);
            assertNull(db.get(0, new byte[] {1}));
            assertArrayEquals(new byte[] {0}, db.get(0, new byte[] {0}).getBytes(0));
        }
    }

    @Test
    void deleteAndAbsentColumnReturnsNull() throws IOException {
        Path dataDir = Files.createTempDirectory("cobble-structured-delete-");
        Config config = new Config().addVolume(dataDir.toString()).numColumns(1).totalBuckets(1);

        try (Db db = Db.open(config)) {
            db.updateSchema().addListColumn(1, ListConfig.defaults()).commit();
            byte[] key = "del-key".getBytes(StandardCharsets.UTF_8);

            // Put only column 0
            db.put(0, key, 0, ColumnValue.ofBytes("val".getBytes(StandardCharsets.UTF_8)));

            Row row = db.get(0, key);
            assertNotNull(row);
            assertNotNull(row.getBytes(0));
            assertNull(row.getColumnValue(1)); // column 1 not written

            // Delete column 0
            db.delete(0, key, 0);

            Row afterDelete = db.get(0, key);
            // After deleting the only non-null column, row may still exist but be empty or null
            if (afterDelete != null) {
                assertNull(afterDelete.getBytes(0));
            }

            // Non-existent key returns null
            assertNull(db.get(0, "no-such-key".getBytes(StandardCharsets.UTF_8)));
        }
    }

    @Test
    void typedScanCursorYieldsTypedRows() throws IOException {
        Path dataDir = Files.createTempDirectory("cobble-structured-scan-");
        Config config = new Config().addVolume(dataDir.toString()).numColumns(1).totalBuckets(1);

        try (Db db = Db.open(config)) {
            db.updateSchema().addListColumn(1, ListConfig.of(50, ListRetainMode.LAST)).commit();
            int count = 50;
            for (int i = 0; i < count; i++) {
                byte[] key = String.format("scan-%04d", i).getBytes(StandardCharsets.UTF_8);
                db.put(
                        0,
                        key,
                        0,
                        ColumnValue.ofBytes(("bytes-" + i).getBytes(StandardCharsets.UTF_8)));
                // Use merge for column 1 so it does not overwrite column 0
                db.merge(
                        0,
                        key,
                        1,
                        ColumnValue.ofList(
                                new byte[][] {
                                    ("el-" + i).getBytes(StandardCharsets.UTF_8),
                                }));
            }

            // Sanity check: verify get returns both columns for first key
            Row getRow = db.get(0, String.format("scan-%04d", 0).getBytes(StandardCharsets.UTF_8));
            assertNotNull(getRow, "get returned null for scan-0000");
            assertNotNull(
                    getRow.getColumnValue(0),
                    "get: column 0 null; colcount=" + getRow.getColumnCount());
            assertNotNull(
                    getRow.getColumnValue(1),
                    "get: column 1 null; colcount=" + getRow.getColumnCount());

            // Full range scan
            byte[] start = "scan-".getBytes(StandardCharsets.UTF_8);
            byte[] end = "scan-~".getBytes(StandardCharsets.UTF_8);

            List<Row> allRows = new ArrayList<Row>();
            try (ScanCursor cursor = db.scan(0, start, end)) {
                Row firstScanned = cursor.nextRow();
                assertNotNull(firstScanned, "scan should have at least one row");
                assertEquals(0, firstScanned.getBucket());
                assertEquals(
                        2, firstScanned.getColumnCount(), "first scan row should have 2 entries");
                allRows.add(firstScanned);
                for (Row row = cursor.nextRow(); row != null; row = cursor.nextRow()) {
                    allRows.add(row);
                }
            }

            assertEquals(count, allRows.size());

            try (ScanOptions scanOptions = new ScanOptions().maxRows(3)) {
                int limitedRows = 0;
                try (ScanCursor cursor = db.scanWithOptions(0, start, end, scanOptions)) {
                    for (Row ignored : cursor) {
                        limitedRows++;
                    }
                }
                assertTrue(limitedRows > 0 && limitedRows <= 3);
            }

            // Debug: check first row details
            Row firstRow = allRows.get(0);
            int colCount = firstRow.getColumnCount();
            assertEquals(2, colCount, "first scan row should have 2 columns");

            // Verify typed content
            for (int i = 0; i < count; i++) {
                Row row = allRows.get(i);
                assertEquals(0, row.getBucket());
                String expectedKey = String.format("scan-%04d", i);
                assertArrayEquals(expectedKey.getBytes(StandardCharsets.UTF_8), row.getKey());

                // Column 0: bytes
                assertNotNull(
                        row.getColumnValue(0),
                        "column 0 null for key " + expectedKey + " at index " + i);
                assertTrue(row.getColumnValue(0).isBytes());
                assertArrayEquals(("bytes-" + i).getBytes(StandardCharsets.UTF_8), row.getBytes(0));

                // Column 1: list
                assertNotNull(
                        row.getColumnValue(1),
                        "column 1 null for key "
                                + expectedKey
                                + " at index "
                                + i
                                + " colCount="
                                + row.getColumnCount()
                                + " col0="
                                + row.getColumnValue(0));
                assertTrue(row.getColumnValue(1).isList());
                byte[][] list = row.getList(1);
                assertEquals(1, list.length);
                assertArrayEquals(("el-" + i).getBytes(StandardCharsets.UTF_8), list[0]);
            }
        }
    }

    @Test
    void structuredScanSupportsOpenEndedBounds() throws IOException {
        Path dataDir = Files.createTempDirectory("cobble-structured-open-scan-bounds-");
        Config config = new Config().addVolume(dataDir.toString()).numColumns(1).totalBuckets(1);

        try (Db db = Db.open(config)) {
            for (int i = 0; i < 6; i++) {
                db.put(
                        0,
                        String.format("st-open-%04d", i).getBytes(StandardCharsets.UTF_8),
                        0,
                        ColumnValue.ofBytes(
                                String.format("st-open-v-value-%d-payload", i)
                                        .getBytes(StandardCharsets.UTF_8)));
            }

            try (ScanOptions options = new ScanOptions().columns(0);
                    ScanCursor cursor =
                            db.scanWithOptions(
                                    0,
                                    "st-open-0002".getBytes(StandardCharsets.UTF_8),
                                    null,
                                    options)) {
                List<String> keys = new ArrayList<>();
                for (Row row : cursor) {
                    keys.add(new String(row.getKey(), StandardCharsets.UTF_8));
                    assertArrayEquals(
                            String.format("st-open-v-value-%d-payload", keys.size() + 1)
                                    .getBytes(StandardCharsets.UTF_8),
                            row.getBytes(0));
                }
                assertEquals(4, keys.size());
                assertEquals("st-open-0002", keys.get(0));
                assertEquals("st-open-0005", keys.get(3));
            }
        }
    }

    @Test
    void mixedSchemaWithDefaultBytesColumns() throws IOException {
        Path dataDir = Files.createTempDirectory("cobble-structured-default-");
        Config config = new Config().addVolume(dataDir.toString()).numColumns(2).totalBuckets(1);

        try (Db db = Db.open(config)) {
            db.updateSchema().addListColumn(2, ListConfig.of(10, ListRetainMode.FIRST)).commit();
            byte[] key = "mixed".getBytes(StandardCharsets.UTF_8);

            // Write all three columns
            db.put(0, key, 0, "col0".getBytes(StandardCharsets.UTF_8));
            db.put(0, key, 1, "col1".getBytes(StandardCharsets.UTF_8));
            db.put(
                    0,
                    key,
                    2,
                    ColumnValue.ofList(
                            new byte[][] {
                                "x".getBytes(StandardCharsets.UTF_8),
                                "y".getBytes(StandardCharsets.UTF_8),
                            }));

            Row row = db.get(0, key);
            assertNotNull(row);
            assertEquals(3, row.getColumnCount());

            // Columns 0 and 1: bytes (default schema)
            assertArrayEquals("col0".getBytes(StandardCharsets.UTF_8), row.getBytes(0));
            assertArrayEquals("col1".getBytes(StandardCharsets.UTF_8), row.getBytes(1));

            // Column 2: list
            byte[][] list = row.getList(2);
            assertEquals(2, list.length);
            assertArrayEquals("x".getBytes(StandardCharsets.UTF_8), list[0]);
            assertArrayEquals("y".getBytes(StandardCharsets.UTF_8), list[1]);
        }
    }

    @Test
    void shrinkAndExpandBucketRoundTripKeepsStructuredData() throws IOException {
        Path sharedDir = Files.createTempDirectory("cobble-structured-rescale-shared-");
        Config config = new Config().addVolume(sharedDir.toString()).numColumns(1).totalBuckets(4);

        try (Db source = Db.open(config, 2, 3)) {
            source.updateSchema().addBytesColumn("value-state", 0).commit();
            source.put(
                    2,
                    "bucket-2".getBytes(StandardCharsets.UTF_8),
                    "value-state",
                    0,
                    "value-2".getBytes(StandardCharsets.UTF_8));
            ShardSnapshot snapshot = source.snapshot();
            assertTrue(source.retainSnapshot(snapshot.snapshotId));

            try (Db target = Db.open(config, 0, 1)) {
                target.updateSchema().addBytesColumn("value-state", 0).commit();
                target.put(
                        0,
                        "bucket-0".getBytes(StandardCharsets.UTF_8),
                        "value-state",
                        0,
                        "value-0".getBytes(StandardCharsets.UTF_8));

                assertTrue(
                        target.expandBucket(
                                        source.id(),
                                        snapshot.snapshotId,
                                        new int[] {2},
                                        new int[] {3},
                                        ImportStorageMode.ADOPT_ASYNC)
                                >= 0L);
                target.waitForImportAdoption(10_000L);
                for (ImportStorageMode mode : ImportStorageMode.values()) {
                    try (Db fresh =
                                    Db.openNewWithSnapshot(
                                            config,
                                            source.id(),
                                            snapshot.snapshotId,
                                            new int[] {2},
                                            new int[] {2},
                                            mode);
                            Db manifest =
                                    Db.openNewWithManifestPath(
                                            config,
                                            snapshot.manifestPath,
                                            new int[] {2},
                                            new int[] {2},
                                            mode)) {
                        assertNotEquals(source.id(), fresh.id());
                        assertNotEquals(source.id(), manifest.id());
                        fresh.waitForImportAdoption(10_000L);
                        manifest.waitForImportAdoption(10_000L);
                        assertNotNull(
                                fresh.get(
                                        2,
                                        "bucket-2".getBytes(StandardCharsets.UTF_8),
                                        "value-state"));
                        assertNotNull(
                                manifest.get(
                                        2,
                                        "bucket-2".getBytes(StandardCharsets.UTF_8),
                                        "value-state"));
                    }
                }

                Row expanded =
                        target.get(2, "bucket-2".getBytes(StandardCharsets.UTF_8), "value-state");
                assertNotNull(expanded);
                assertArrayEquals("value-2".getBytes(StandardCharsets.UTF_8), expanded.getBytes(0));

                assertTrue(target.shrinkBucket(new int[] {2}, new int[] {3}) >= 0L);
                assertNotNull(
                        target.get(0, "bucket-0".getBytes(StandardCharsets.UTF_8), "value-state"));
                assertNull(
                        target.get(2, "bucket-2".getBytes(StandardCharsets.UTF_8), "value-state"));

                assertThrows(
                        IllegalArgumentException.class,
                        () ->
                                target.expandBucketFromManifest(
                                        source.id(),
                                        snapshot.manifestPath,
                                        new int[] {2},
                                        new int[] {3},
                                        null,
                                        new RescaleOptions()));
                assertThrows(
                        IllegalArgumentException.class,
                        () ->
                                target.expandBucketFromManifest(
                                        source.id(),
                                        snapshot.manifestPath,
                                        new int[] {2},
                                        new int[] {3},
                                        ImportStorageMode.REFERENCE_PERSISTENT,
                                        null));
                assertThrows(
                        IllegalArgumentException.class,
                        () -> target.shrinkBucket(new int[] {2}, new int[] {3}, null));

                for (boolean fromManifest : new boolean[] {false, true}) {
                    for (int mask = 0; mask < 4; mask++) {
                        RescaleOptions options = new RescaleOptions();
                        assertTrue(options.snapshotBefore);
                        assertTrue(options.snapshotAfter);
                        options.snapshotBefore = (mask & 1) != 0;
                        options.snapshotAfter = (mask & 2) != 0;
                        int immediateSnapshots =
                                (options.snapshotBefore ? 1 : 0) + (options.snapshotAfter ? 1 : 0);
                        ShardSnapshot before = target.snapshot();
                        long imported =
                                fromManifest
                                        ? target.expandBucketFromManifest(
                                                source.id(),
                                                snapshot.manifestPath,
                                                new int[] {2},
                                                new int[] {3},
                                                ImportStorageMode.REFERENCE_PERSISTENT,
                                                options)
                                        : target.expandBucket(
                                                source.id(),
                                                snapshot.snapshotId,
                                                new int[] {2},
                                                new int[] {3},
                                                ImportStorageMode.REFERENCE_PERSISTENT,
                                                options);
                        assertEquals(snapshot.snapshotId, imported);
                        assertArrayEquals(
                                "value-2".getBytes(StandardCharsets.UTF_8),
                                target.get(
                                                2,
                                                "bucket-2".getBytes(StandardCharsets.UTF_8),
                                                "value-state")
                                        .getBytes(0));
                        ShardSnapshot expandedSnapshot = target.snapshot();
                        assertEquals(
                                before.snapshotId + immediateSnapshots + 1,
                                expandedSnapshot.snapshotId);
                        assertEquals(3, expandedSnapshot.ranges.get(0).end);
                        assertEquals(
                                options.snapshotAfter ? 3 : 1,
                                target.getShardSnapshot(expandedSnapshot.snapshotId - 1)
                                        .ranges
                                        .get(0)
                                        .end);
                        long preShrink = target.shrinkBucket(new int[] {2}, new int[] {3}, options);
                        assertEquals(
                                options.snapshotBefore ? expandedSnapshot.snapshotId + 1 : -1L,
                                preShrink);
                        if (options.snapshotBefore) {
                            assertEquals(3, target.getShardSnapshot(preShrink).ranges.get(0).end);
                        }
                        assertArrayEquals(
                                "value-0".getBytes(StandardCharsets.UTF_8),
                                target.get(
                                                0,
                                                "bucket-0".getBytes(StandardCharsets.UTF_8),
                                                "value-state")
                                        .getBytes(0));
                        assertNull(
                                target.get(
                                        2,
                                        "bucket-2".getBytes(StandardCharsets.UTF_8),
                                        "value-state"));
                        ShardSnapshot shrunk = target.snapshot();
                        assertEquals(
                                expandedSnapshot.snapshotId + immediateSnapshots + 1,
                                shrunk.snapshotId);
                        assertEquals(1, shrunk.ranges.get(0).end);
                        assertEquals(
                                options.snapshotAfter ? 1 : 3,
                                target.getShardSnapshot(shrunk.snapshotId - 1).ranges.get(0).end);
                    }
                }
            }
        }
    }

    @Test
    void openWithBucketRangeLimitsOwnedBuckets() throws IOException {
        Path dataDir = Files.createTempDirectory("cobble-structured-open-range-");
        Config config = new Config().addVolume(dataDir.toString()).numColumns(1).totalBuckets(4);

        try (Db db = Db.open(config, 1, 2)) {
            db.updateSchema().addBytesColumn("value-state", 0).commit();
            db.put(
                    1,
                    "bucket-1".getBytes(StandardCharsets.UTF_8),
                    "value-state",
                    0,
                    "value-1".getBytes(StandardCharsets.UTF_8));
            ShardSnapshot snapshot = db.snapshot();
            assertEquals(1, snapshot.ranges.size());
            assertEquals(1, snapshot.ranges.get(0).start);
            assertEquals(2, snapshot.ranges.get(0).end);
        }
    }

    @Test
    void listRetainLastCapEnforced() throws IOException {
        Path dataDir = Files.createTempDirectory("cobble-structured-cap-");
        Config config = new Config().addVolume(dataDir.toString()).numColumns(0).totalBuckets(1);

        try (Db db = Db.open(config)) {
            db.updateSchema().addListColumn(0, ListConfig.of(3, ListRetainMode.LAST)).commit();
            byte[] key = "cap-key".getBytes(StandardCharsets.UTF_8);

            // Put initial list of 2
            db.put(
                    0,
                    key,
                    0,
                    ColumnValue.ofList(
                            new byte[][] {
                                "a".getBytes(StandardCharsets.UTF_8),
                                "b".getBytes(StandardCharsets.UTF_8),
                            }));

            // Merge 3 more (total 5, should be capped to last 3)
            db.merge(
                    0,
                    key,
                    0,
                    ColumnValue.ofList(
                            new byte[][] {
                                "c".getBytes(StandardCharsets.UTF_8),
                                "d".getBytes(StandardCharsets.UTF_8),
                                "e".getBytes(StandardCharsets.UTF_8),
                            }));

            Row row = db.get(0, key);
            assertNotNull(row);
            byte[][] list = row.getList(0);
            assertEquals(3, list.length);
            // Retain last: should keep c, d, e
            assertArrayEquals("c".getBytes(StandardCharsets.UTF_8), list[0]);
            assertArrayEquals("d".getBytes(StandardCharsets.UTF_8), list[1]);
            assertArrayEquals("e".getBytes(StandardCharsets.UTF_8), list[2]);
        }
    }

    @Test
    void structuredDistributedScanPlanSplitCursorRoundTrip() throws IOException {
        Path dataDir = Files.createTempDirectory("cobble-structured-dist-scan-");
        Config config = new Config().addVolume(dataDir.toString()).numColumns(1).totalBuckets(1);

        try (Db db = Db.open(config)) {
            db.updateSchema().addListColumn(1, ListConfig.of(50, ListRetainMode.LAST)).commit();
            int count = 40;
            for (int i = 0; i < count; i++) {
                byte[] key = String.format("dscan-%04d", i).getBytes(StandardCharsets.UTF_8);
                db.put(
                        0,
                        key,
                        0,
                        ColumnValue.ofBytes(("bytes-" + i).getBytes(StandardCharsets.UTF_8)));
                db.merge(
                        0,
                        key,
                        1,
                        ColumnValue.ofList(
                                new byte[][] {
                                    ("el-" + i).getBytes(StandardCharsets.UTF_8),
                                }));
            }

            ShardSnapshot shardSnapshot = db.snapshot();
            assertNotNull(shardSnapshot);
            assertNotNull(shardSnapshot.columnFamilies);
            assertEquals(0, shardSnapshot.columnFamilies.get("default").id);
            assertTrue(db.retainSnapshot(shardSnapshot.snapshotId));

            GlobalSnapshot globalSnapshot;
            try (DbCoordinator coordinator = DbCoordinator.open(config)) {
                globalSnapshot =
                        coordinator.materializeGlobalSnapshot(
                                1,
                                shardSnapshot.snapshotId,
                                java.util.Collections.singletonList(shardSnapshot));
            }
            assertNotNull(globalSnapshot);
            assertNotNull(globalSnapshot.columnFamilyIds);
            assertEquals(Integer.valueOf(0), globalSnapshot.columnFamilyIds.get("default"));

            StructuredScanPlan plan =
                    StructuredScanPlan.fromGlobalSnapshot(globalSnapshot)
                            .withStart("dscan-0010".getBytes(StandardCharsets.UTF_8))
                            .withEnd("dscan-0030".getBytes(StandardCharsets.UTF_8));
            java.util.List<StructuredScanSplit> splits = plan.splits();
            assertEquals(1, splits.size());

            StructuredScanSplit split = StructuredScanSplit.fromJson(splits.get(0).toJson());
            try (ScanOptions options = new ScanOptions().columns(1);
                    ScanCursor cursor = split.openScannerWithOptions(config, options)) {
                java.util.List<Row> rows = new ArrayList<Row>();
                for (Row row : cursor) {
                    rows.add(row);
                }
                assertEquals(20, rows.size());
                for (int i = 0; i < rows.size(); i++) {
                    int expected = 10 + i;
                    Row row = rows.get(i);
                    assertEquals(0, row.getBucket());
                    assertArrayEquals(
                            String.format("dscan-%04d", expected).getBytes(StandardCharsets.UTF_8),
                            row.getKey());
                    assertEquals(1, row.getColumnCount());
                    assertNotNull(row.getColumnValue(0));
                    assertTrue(row.getColumnValue(0).isList());
                    byte[][] list = row.getList(0);
                    assertEquals(1, list.length);
                    assertArrayEquals(("el-" + expected).getBytes(StandardCharsets.UTF_8), list[0]);
                }
            }
        }
    }

    @Test
    void structuredScanSplitPreservesBoundaryMetadata() {
        ShardSnapshot shardSnapshot = new ShardSnapshot();
        shardSnapshot.dbId = "db-1";
        shardSnapshot.snapshotId = 17L;
        ShardSnapshot.Range range = new ShardSnapshot.Range();
        range.start = 2;
        range.end = 4;
        shardSnapshot.ranges = Collections.singletonList(range);

        StructuredScanSplit split =
                new StructuredScanSplit(shardSnapshot, new byte[] {1}, new byte[] {9});
        StructuredScanSplit rebound =
                new StructuredScanSplit(shardSnapshot, new byte[] {2, 3}, new byte[] {7});
        StructuredScanSplit.Partition partition = rebound.splitAfter(3, new byte[] {5, 6});

        assertSame(shardSnapshot, split.shard);
        assertArrayEquals(new byte[] {1}, split.start);
        assertArrayEquals(new byte[] {9}, split.end);
        assertNull(split.startBucket);
        assertNull(split.startKeyExclusive);
        assertNull(split.endBucket);
        assertNull(split.endKeyInclusive);
        assertSame(shardSnapshot, partition.before.shard);
        assertEquals(Integer.valueOf(3), partition.before.endBucket);
        assertArrayEquals(new byte[] {5, 6}, partition.before.endKeyInclusive);
        assertSame(shardSnapshot, partition.after.shard);
        assertEquals(Integer.valueOf(3), partition.after.startBucket);
        assertArrayEquals(new byte[] {5, 6}, partition.after.startKeyExclusive);
    }

    @Test
    void structuredDirectBufferApisHandleFitAndOverflow() throws IOException {
        Path dataDir = Files.createTempDirectory("cobble-structured-direct-");
        Config config = new Config().addVolume(dataDir.toString()).numColumns(1).totalBuckets(1);

        byte[] smallKey = "direct-small".getBytes(StandardCharsets.UTF_8);
        byte[] largeKey = "direct-large".getBytes(StandardCharsets.UTF_8);
        byte[] smallValue = "small-structured-value".getBytes(StandardCharsets.UTF_8);
        byte[] largeValue = new byte[4096];
        for (int i = 0; i < largeValue.length; i++) {
            largeValue[i] = (byte) ('a' + (i % 26));
        }

        try (Db db = Db.open(config)) {
            db.put(0, smallKey, 0, ColumnValue.ofBytes(smallValue));
            db.put(0, largeKey, 0, ColumnValue.ofBytes(largeValue));

            try (ReadOptions options = ReadOptions.forColumns(0);
                    DirectRow small = db.getDirectWithOptions(0, smallKey, options)) {
                assertNotNull(small);
                assertArrayEquals(smallValue, readDirectBytes(small.getBytes(0)));
            }

            try (ReadOptions options = ReadOptions.forColumns(0);
                    DirectRow large = db.getDirectWithOptions(0, largeKey, options)) {
                assertNotNull(large);
                assertArrayEquals(largeValue, readDirectBytes(large.getBytes(0)));
            }

            ByteBuffer keyBuffer = ByteBuffer.allocateDirect(largeKey.length);
            ((Buffer) keyBuffer).clear();
            keyBuffer.put(largeKey);
            ((Buffer) keyBuffer).flip();
            try (ReadOptions options = ReadOptions.forColumns(0);
                    DirectRow large = db.getDirectWithOptions(0, keyBuffer, options)) {
                assertNotNull(large);
                assertArrayEquals(largeValue, readDirectBytes(large.getBytes(0)));
            }

            ByteBuffer paddedKeyBuffer = ByteBuffer.allocateDirect(largeKey.length + 32);
            ((Buffer) paddedKeyBuffer).clear();
            paddedKeyBuffer.put(largeKey);
            paddedKeyBuffer.put((byte) 'x');
            ((Buffer) paddedKeyBuffer).position(paddedKeyBuffer.capacity());
            try (ReadOptions options = ReadOptions.forColumns(0);
                    DirectRow large =
                            db.getDirectWithOptions(0, paddedKeyBuffer, largeKey.length, options)) {
                assertNotNull(large);
                assertArrayEquals(largeValue, readDirectBytes(large.getBytes(0)));
            }
        }
    }

    @Test
    void structuredDirectEncodedListWriteAndMergeHandleFitAndOverflow() throws IOException {
        Path dataDir = Files.createTempDirectory("cobble-structured-direct-list-");
        Config config = new Config().addVolume(dataDir.toString()).numColumns(1).totalBuckets(1);

        byte[] key = "direct-list".getBytes(StandardCharsets.UTF_8);
        byte[] smallElement = "direct-list-small".getBytes(StandardCharsets.UTF_8);
        byte[] largeElement = largeValueBytes("direct-list-large", 0, 4096);
        byte[] tailElement = "direct-list-tail".getBytes(StandardCharsets.UTF_8);

        try (Db db = Db.open(config)) {
            db.updateSchema().addListColumn(0, ListConfig.of(10, ListRetainMode.LAST)).commit();

            ByteBuffer keyBuffer = directBufferOf(key);
            DirectListValueBuilder builder = new DirectListValueBuilder(256);
            builder.beginElement();
            builder.outputStream().write(smallElement);
            builder.finishElement();
            db.putEncodedListDirectWithOptions(
                    0, keyBuffer, key.length, 0, builder.buffer(), builder.length(), null);

            try (ReadOptions options = ReadOptions.forColumns(0);
                    DirectRow row = db.getDirectWithOptions(0, keyBuffer, key.length, options)) {
                assertNotNull(row);
                assertFalse(row.isNull(0));
                assertEquals(1, row.getListElementCount(0));
                assertArrayEquals(smallElement, readDirectBytes(row.getListElement(0, 0)));
            }

            builder.clear();
            builder.append(directBufferOf(largeElement), largeElement.length);
            builder.append(tailElement);
            db.mergeEncodedListDirectWithOptions(
                    0, keyBuffer, key.length, 0, builder.buffer(), builder.length(), null);

            Row typed = db.get(0, key);
            assertNotNull(typed);
            byte[][] list = typed.getList(0);
            assertEquals(3, list.length);
            assertArrayEquals(smallElement, list[0]);
            assertArrayEquals(largeElement, list[1]);
            assertArrayEquals(tailElement, list[2]);

            try (ReadOptions options = ReadOptions.forColumns(0);
                    DirectRow row = db.getDirectWithOptions(0, keyBuffer, key.length, options)) {
                assertNotNull(row);
                assertFalse(row.isNull(0));
                assertEquals(3, row.getListElementCount(0));
                assertArrayEquals(smallElement, readDirectBytes(row.getListElement(0, 0)));
                assertArrayEquals(largeElement, readDirectBytes(row.getListElement(0, 1)));
                assertArrayEquals(tailElement, readDirectBytes(row.getListElement(0, 2)));
            }

            try (ReadOptions options = ReadOptions.forColumns(0);
                    DirectEncodedRow row =
                            db.getDirectEncodedRowWithOptions(0, keyBuffer, key.length, options)) {
                assertNotNull(row);
                List<String> decoded =
                        row.decodeListColumn(
                                0,
                                input ->
                                        new String(
                                                readInputStreamBytes(input),
                                                StandardCharsets.UTF_8));
                assertEquals(3, decoded.size());
                assertEquals(new String(smallElement, StandardCharsets.UTF_8), decoded.get(0));
                assertEquals(new String(largeElement, StandardCharsets.UTF_8), decoded.get(1));
                assertEquals(new String(tailElement, StandardCharsets.UTF_8), decoded.get(2));
            }
        }
    }

    @Test
    void structuredDirectEncodedRowBytesDecoderRoundTrip() throws IOException {
        Path dataDir = Files.createTempDirectory("cobble-structured-direct-encoded-bytes-");
        Config config = new Config().addVolume(dataDir.toString()).numColumns(1).totalBuckets(1);
        byte[] key = "encoded-bytes".getBytes(StandardCharsets.UTF_8);
        byte[] value = "encoded-bytes-value".getBytes(StandardCharsets.UTF_8);

        try (Db db = Db.open(config)) {
            db.put(0, key, 0, ColumnValue.ofBytes(value));
            try (ReadOptions options = ReadOptions.forColumns(0);
                    DirectEncodedRow row = db.getDirectEncodedRowWithOptions(0, key, options)) {
                assertNotNull(row);
                assertEquals(1, row.columnCount());
                byte[] decoded = row.decodeBytesColumn(0, StructuredDbTest::readInputStreamBytes);
                assertArrayEquals(value, decoded);
            }
        }
    }

    @Test
    void structuredDirectEncodedListWriteRejectsBytesColumn() throws IOException {
        Path dataDir = Files.createTempDirectory("cobble-structured-direct-list-column-check-");
        Config config = new Config().addVolume(dataDir.toString()).numColumns(1).totalBuckets(1);

        byte[] key = "direct-list-bytes-column".getBytes(StandardCharsets.UTF_8);
        try (Db db = Db.open(config)) {
            ByteBuffer keyBuffer = directBufferOf(key);
            DirectListValueBuilder builder = new DirectListValueBuilder(64);
            builder.append("value".getBytes(StandardCharsets.UTF_8));

            IllegalStateException putError =
                    assertThrows(
                            IllegalStateException.class,
                            () ->
                                    db.putEncodedListDirectWithOptions(
                                            0,
                                            keyBuffer,
                                            key.length,
                                            0,
                                            builder.buffer(),
                                            builder.length(),
                                            null));
            assertTrue(putError.getMessage().contains("not a LIST column"));

            IllegalStateException mergeError =
                    assertThrows(
                            IllegalStateException.class,
                            () ->
                                    db.mergeEncodedListDirectWithOptions(
                                            0,
                                            keyBuffer,
                                            key.length,
                                            0,
                                            builder.buffer(),
                                            builder.length(),
                                            null));
            assertTrue(mergeError.getMessage().contains("not a LIST column"));
        }
    }

    @Test
    void structuredDirectScanCursorHandlesFitAndOverflow() throws IOException {
        Path dataDir = Files.createTempDirectory("cobble-structured-direct-scan-");
        Config config = new Config().addVolume(dataDir.toString()).numColumns(1).totalBuckets(1);

        try (Db db = Db.open(config)) {
            for (int i = 0; i < 8; i++) {
                byte[] key = String.format("direct-scan-%02d", i).getBytes(StandardCharsets.UTF_8);
                byte[] value =
                        i == 4
                                ? largeValueBytes("direct-scan-large", i, 4096)
                                : ("direct-scan-value-" + i).getBytes(StandardCharsets.UTF_8);
                db.put(0, key, 0, ColumnValue.ofBytes(value));
            }

            byte[] start = "direct-scan-02".getBytes(StandardCharsets.UTF_8);
            byte[] end = "direct-scan-07".getBytes(StandardCharsets.UTF_8);
            ByteBuffer startBuffer = ByteBuffer.allocateDirect(start.length + 8);
            ByteBuffer endBuffer = ByteBuffer.allocateDirect(end.length + 8);
            ((Buffer) startBuffer).clear();
            startBuffer.put(start);
            ((Buffer) endBuffer).clear();
            endBuffer.put(end);

            try (ScanOptions options = new ScanOptions().columns(0);
                    DirectScanCursor cursor =
                            db.scanDirectWithOptions(
                                    0, startBuffer, start.length, endBuffer, end.length, options)) {
                java.util.List<byte[]> seenKeys = new ArrayList<>();
                java.util.List<byte[]> seenValues = new ArrayList<>();
                for (DirectScanRow row : cursor) {
                    assertEquals(0, row.getBucket());
                    seenKeys.add(readDirectBytes(row.getKey()));
                    seenValues.add(
                            row.decodeBytesColumn(0, StructuredDbTest::readInputStreamBytes));
                }

                assertEquals(5, seenKeys.size());
                for (int i = 0; i < seenKeys.size(); i++) {
                    int expected = i + 2;
                    assertArrayEquals(
                            String.format("direct-scan-%02d", expected)
                                    .getBytes(StandardCharsets.UTF_8),
                            seenKeys.get(i));
                    byte[] expectedValue =
                            expected == 4
                                    ? largeValueBytes("direct-scan-large", expected, 4096)
                                    : ("direct-scan-value-" + expected)
                                            .getBytes(StandardCharsets.UTF_8);
                    assertArrayEquals(expectedValue, seenValues.get(i));
                }
            }
        }
    }

    @Test
    void structuredDirectScanCursorSupportsNextRowTraversal() throws IOException {
        Path dataDir = Files.createTempDirectory("cobble-structured-direct-encoded-scan-");
        Config config = new Config().addVolume(dataDir.toString()).numColumns(1).totalBuckets(1);

        try (Db db = Db.open(config)) {
            for (int i = 0; i < 5; i++) {
                byte[] key = String.format("encoded-scan-%02d", i).getBytes(StandardCharsets.UTF_8);
                byte[] value = ("encoded-scan-value-" + i).getBytes(StandardCharsets.UTF_8);
                db.put(0, key, 0, ColumnValue.ofBytes(value));
            }

            byte[] start = "encoded-scan-00".getBytes(StandardCharsets.UTF_8);
            byte[] end = "encoded-scan-05".getBytes(StandardCharsets.UTF_8);
            ByteBuffer startBuffer = ByteBuffer.allocateDirect(start.length + 8);
            ByteBuffer endBuffer = ByteBuffer.allocateDirect(end.length + 8);
            ((Buffer) startBuffer).clear();
            startBuffer.put(start);
            ((Buffer) endBuffer).clear();
            endBuffer.put(end);

            try (ScanOptions options = new ScanOptions().columns(0);
                    DirectScanCursor cursor =
                            db.scanDirectWithOptions(
                                    0, startBuffer, start.length, endBuffer, end.length, options)) {
                List<String> seen = new ArrayList<>();
                while (true) {
                    DirectScanRow row = cursor.nextRow();
                    if (row == null) {
                        break;
                    }
                    assertEquals(0, row.getBucket());
                    String keyString =
                            new String(readDirectBytes(row.getKey()), StandardCharsets.UTF_8);
                    String valueString =
                            new String(
                                    row.decodeBytesColumn(
                                            0, StructuredDbTest::readInputStreamBytes),
                                    StandardCharsets.UTF_8);
                    seen.add(keyString + "=" + valueString);
                }

                assertEquals(5, seen.size());
                assertEquals("encoded-scan-00=encoded-scan-value-0", seen.get(0));
                assertEquals("encoded-scan-04=encoded-scan-value-4", seen.get(4));
            }
        }
    }

    @Test
    void structuredDirectScanCursorSupportsBatchedTraversalAndOverflow() throws IOException {
        Path dataDir = Files.createTempDirectory("cobble-structured-direct-batch-scan-");
        Config config = new Config().addVolume(dataDir.toString()).numColumns(1).totalBuckets(1);

        try (Db db = Db.open(config)) {
            for (int i = 0; i < 8; i++) {
                byte[] key = String.format("batch-scan-%02d", i).getBytes(StandardCharsets.UTF_8);
                byte[] value =
                        i == 4
                                ? largeValueBytes("batch-scan-large", i, 4096)
                                : ("batch-scan-value-" + i).getBytes(StandardCharsets.UTF_8);
                db.put(0, key, 0, ColumnValue.ofBytes(value));
            }

            byte[] start = "batch-scan-00".getBytes(StandardCharsets.UTF_8);
            byte[] end = "batch-scan-08".getBytes(StandardCharsets.UTF_8);
            ByteBuffer startBuffer = directBufferOf(start);
            ByteBuffer endBuffer = directBufferOf(end);

            try (ScanOptions options = new ScanOptions().columns(0);
                    DirectScanCursor cursor =
                            db.scanDirectWithOptions(
                                    0, startBuffer, start.length, endBuffer, end.length, options)) {
                List<String> seen = new ArrayList<>();
                int[] expectedBatchSizes = {3, 3, 2};
                for (int expectedBatchSize : expectedBatchSizes) {
                    DirectScanBatch batch = cursor.nextBatch(3);
                    assertEquals(expectedBatchSize, batch.size());
                    for (DirectScanRow row : batch) {
                        String key =
                                new String(readDirectBytes(row.getKey()), StandardCharsets.UTF_8);
                        byte[] value =
                                row.decodeBytesColumn(0, StructuredDbTest::readInputStreamBytes);
                        seen.add(key + "=" + value.length);
                    }
                }
                assertTrue(cursor.nextBatch(3).isEmpty());
                assertEquals(8, seen.size());
                assertEquals("batch-scan-00=18", seen.get(0));
                assertEquals("batch-scan-04=4096", seen.get(4));
                assertEquals("batch-scan-07=18", seen.get(7));
            }
        }
    }

    @Test
    void structuredDirectScanCursorRejectsInvalidBatchSize() throws IOException {
        Path dataDir = Files.createTempDirectory("cobble-structured-direct-batch-invalid-");
        Config config = new Config().addVolume(dataDir.toString()).numColumns(1).totalBuckets(1);

        try (Db db = Db.open(config);
                DirectScanCursor cursor = db.scanDirectWithOptions(0, null, 0, null, 0, null)) {
            assertThrows(IllegalArgumentException.class, () -> cursor.nextBatch(0));
        }
    }

    @Test
    void structuredDirectScanBatchHandlesEmptyAndUnboundedRowLimit() throws IOException {
        Path dataDir = Files.createTempDirectory("cobble-structured-direct-batch-empty-");
        Config config = new Config().addVolume(dataDir.toString()).numColumns(1).totalBuckets(1);
        try (Db db = Db.open(config)) {
            try (DirectScanCursor cursor = db.scanDirectWithOptions(0, null, 0, null, 0, null)) {
                assertTrue(cursor.nextBatch(Integer.MAX_VALUE).isEmpty());
                assertTrue(cursor.nextBatch(1).isEmpty());
            }
            db.put(0, new byte[] {1}, 0, ColumnValue.ofBytes(new byte[] {2}));
            try (DirectScanCursor cursor = db.scanDirectWithOptions(0, null, 0, null, 0, null)) {
                DirectScanBatch batch = cursor.nextBatch(Integer.MAX_VALUE);
                assertEquals(1, batch.size());
                assertArrayEquals(new byte[] {1}, readDirectBytes(batch.get(0).getKey()));
                assertTrue(cursor.nextBatch(1).isEmpty());
            }
        }
    }

    @Test
    void structuredDirectScanBatchRejectsImpossibleRowCount() {
        ByteBuffer encoded = ByteBuffer.allocateDirect(2 * Integer.BYTES);
        encoded.putInt(0, Integer.MAX_VALUE);
        assertThrows(
                IllegalStateException.class,
                () -> DirectScanBatch.decode(encoded, encoded.capacity()));
    }

    @Test
    void structuredDirectScanSupportsOpenEndedBounds() throws IOException {
        Path dataDir = Files.createTempDirectory("cobble-structured-direct-open-scan-");
        Config config = new Config().addVolume(dataDir.toString()).numColumns(1).totalBuckets(1);

        try (Db db = Db.open(config)) {
            for (int i = 0; i < 5; i++) {
                byte[] key =
                        String.format("st-direct-open-%02d", i).getBytes(StandardCharsets.UTF_8);
                db.put(
                        0,
                        key,
                        0,
                        ColumnValue.ofBytes(
                                ("st-direct-value-" + i).getBytes(StandardCharsets.UTF_8)));
            }

            byte[] start = "st-direct-open-02".getBytes(StandardCharsets.UTF_8);
            ByteBuffer startBuffer = ByteBuffer.allocateDirect(start.length + 8);
            ((Buffer) startBuffer).clear();
            startBuffer.put(start);

            try (ScanOptions options = new ScanOptions().columns(0);
                    DirectScanCursor cursor =
                            db.scanDirectWithOptions(
                                    0, startBuffer, start.length, null, 0, options)) {
                List<String> keys = new ArrayList<>();
                for (DirectScanRow row : cursor) {
                    keys.add(new String(readDirectBytes(row.getKey()), StandardCharsets.UTF_8));
                    int expectedIndex = keys.size() + 1;
                    assertArrayEquals(
                            ("st-direct-value-" + expectedIndex).getBytes(StandardCharsets.UTF_8),
                            row.decodeBytesColumn(0, StructuredDbTest::readInputStreamBytes));
                }
                assertEquals(3, keys.size());
                assertEquals("st-direct-open-02", keys.get(0));
                assertEquals("st-direct-open-04", keys.get(2));
            }
        }
    }

    @Test
    void structuredDirectScanSupportsNullOptionsAndNextRowTraversal() throws IOException {
        Path dataDir = Files.createTempDirectory("cobble-structured-direct-scan-null-opt-");
        Config config = new Config().addVolume(dataDir.toString()).numColumns(1).totalBuckets(1);

        try (Db db = Db.open(config)) {
            for (int i = 0; i < 3; i++) {
                byte[] key =
                        String.format("st-direct-null-%02d", i).getBytes(StandardCharsets.UTF_8);
                db.put(
                        0,
                        key,
                        0,
                        ColumnValue.ofBytes(("st-value-" + i).getBytes(StandardCharsets.UTF_8)));
            }

            byte[] start = "st-direct-null-00".getBytes(StandardCharsets.UTF_8);
            byte[] end = "st-direct-null-03".getBytes(StandardCharsets.UTF_8);
            ByteBuffer startBuffer = ByteBuffer.allocateDirect(start.length + 8);
            ByteBuffer endBuffer = ByteBuffer.allocateDirect(end.length + 8);
            ((Buffer) startBuffer).clear();
            startBuffer.put(start);
            ((Buffer) endBuffer).clear();
            endBuffer.put(end);

            try (DirectScanCursor cursor =
                    db.scanDirectWithOptions(
                            0, startBuffer, start.length, endBuffer, end.length, null)) {
                DirectScanRow row1 = cursor.nextRow();
                assertNotNull(row1);
                assertEquals(0, row1.getBucket());
                assertEquals(1, row1.getColumnCount());
                assertArrayEquals(start, readDirectBytes(row1.getKey()));
                assertArrayEquals(
                        "st-value-0".getBytes(StandardCharsets.UTF_8),
                        row1.decodeBytesColumn(0, StructuredDbTest::readInputStreamBytes));

                DirectScanRow row2 = cursor.nextRow();
                assertNotNull(row2);
                assertEquals(0, row2.getBucket());
                assertArrayEquals(
                        "st-direct-null-01".getBytes(StandardCharsets.UTF_8),
                        readDirectBytes(row2.getKey()));

                DirectScanRow row3 = cursor.nextRow();
                assertNotNull(row3);
                assertEquals(0, row3.getBucket());
                assertArrayEquals(
                        "st-value-2".getBytes(StandardCharsets.UTF_8),
                        row3.decodeBytesColumn(0, StructuredDbTest::readInputStreamBytes));

                assertNull(cursor.nextRow());
            }
        }
    }

    // ── helpers ──────────────────────────────────────────────────────────────

    private static byte[] readDirectBytes(ByteBuffer buffer) {
        ByteBuffer copy = buffer.duplicate();
        byte[] bytes = new byte[copy.remaining()];
        copy.get(bytes);
        return bytes;
    }

    private static ByteBuffer directBufferOf(byte[] bytes) {
        ByteBuffer buffer = ByteBuffer.allocateDirect(bytes.length);
        ((Buffer) buffer).clear();
        buffer.put(bytes);
        ((Buffer) buffer).flip();
        return buffer;
    }

    private static byte[] readInputStreamBytes(InputStream input) throws IOException {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        byte[] buffer = new byte[256];
        int read;
        while ((read = input.read(buffer)) != -1) {
            out.write(buffer, 0, read);
        }
        return out.toByteArray();
    }

    private static byte[] largeValueBytes(String prefix, int seed, int length) {
        byte[] bytes = new byte[length];
        byte[] prefixBytes = (prefix + "-" + seed + "-").getBytes(StandardCharsets.UTF_8);
        for (int i = 0; i < bytes.length; i++) {
            bytes[i] = prefixBytes[i % prefixBytes.length];
        }
        return bytes;
    }
}
