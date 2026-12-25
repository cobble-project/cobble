package io.cobble;

import io.cobble.structured.ColumnValue;
import io.cobble.structured.Row;
import io.cobble.table.Catalog;
import io.cobble.table.CatalogTable;
import io.cobble.table.DataField;
import io.cobble.table.DirectTableRow;
import io.cobble.table.FileCatalog;
import io.cobble.table.LogicalTypes;
import io.cobble.table.ReadOnlyTable;
import io.cobble.table.RecordType;
import io.cobble.table.Table;
import io.cobble.table.TableIdentifier;
import io.cobble.table.TableKey;
import io.cobble.table.TableProjection;
import io.cobble.table.TableReadEntry;
import io.cobble.table.TableReader;
import io.cobble.table.TableScanCursor;
import io.cobble.table.TableScanPlan;
import io.cobble.table.TableSchema;
import io.cobble.table.TableSchemaChange;
import io.cobble.table.TableSnapshotCommitter;
import io.cobble.table.TableWritePlan;
import io.cobble.table.TableWriterBuilder;
import io.cobble.table.Value;
import io.cobble.table.ValueCodec;

import com.google.gson.Gson;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.lang.reflect.Field;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.nio.Buffer;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

import static org.junit.jupiter.api.Assertions.*;

class DbBindingTest {

    @Test
    void writableDatabasesExposeRuntimeMemoryLimits(@TempDir Path root) {
        Config config = new Config().addVolume(root.toUri().toString()).totalBuckets(1);
        config.memtableCapacity = 64 * 1024;
        config.memtableBufferCount = 2;
        config.blockCacheSize = 0;
        byte[] key = {1};
        byte[] value = {2};
        Db raw = Db.open(config);
        try (Db db = raw) {
            db.put(0, key, 0, value);
            db.reconfigureMemory(3L << 30, 3);
            MemoryUsage sample = db.memoryUsage();
            assertEquals(3L << 30, sample.blockCacheSizeBytes());
            assertEquals(3, sample.memtableBufferCount());
            assertEquals(3L * config.memtableCapacity, sample.memtableBudgetBytes());
            assertEquals(config.memtableCapacity.longValue(), sample.memtableUsedBytes());
            assertThrows(IllegalArgumentException.class, () -> db.reconfigureMemory(-1, 2));
            assertThrows(IllegalArgumentException.class, () -> db.reconfigureMemory(0, 0));
            assertEquals(3, db.memoryUsage().memtableBufferCount());
            db.reconfigureMemory(0, 1);
            assertArrayEquals(value, db.get(0, key, 0));
            assertEquals(0, db.memoryUsage().blockCacheUsedBytes());
            assertEquals(3, sample.memtableBufferCount());
        }
        assertThrows(IllegalStateException.class, raw::memoryUsage);
        assertThrows(IllegalStateException.class, () -> raw.reconfigureMemory(0, 1));
        try (SingleDb db = SingleDb.open(config)) {
            db.reconfigureMemory(1024, 3);
            assertEquals(1024, db.memoryUsage().blockCacheSizeBytes());
        }
        try (io.cobble.structured.Db db = io.cobble.structured.Db.open(config)) {
            db.reconfigureMemory(1024, 3);
            assertEquals(3, db.memoryUsage().memtableBufferCount());
        }
        try (io.cobble.structured.SingleDb db = io.cobble.structured.SingleDb.open(config)) {
            db.reconfigureMemory(1024, 3);
            assertEquals(3L * config.memtableCapacity, db.memoryUsage().memtableBudgetBytes());
        }
    }

    @Test
    void tableOrdinaryPointReadsUseDirectIoWithoutUnsafeAccess() throws Exception {
        Path dataDir = Files.createTempDirectory("cobble-java-table-direct-point-");
        Config config = new Config().addVolume(dataDir.toString()).numColumns(1).totalBuckets(1);
        TableSchema schema =
                new TableSchema(
                        Arrays.asList(
                                new DataField(1, "id", LogicalTypes.int64()),
                                new DataField(2, "payload", LogicalTypes.binary())),
                        Collections.singletonList(1L),
                        Collections.singletonList(1L));
        List<Value> row = Arrays.asList(Value.int64(1), Value.binary(new byte[] {4, 5, 6}));
        try (Db db = Db.open(config);
                Table table = Table.create(db, "direct", schema)) {
            table.put(row);
            TableKey key = table.keyBuilder().push(row.get(0)).build();
            assertEquals(row, table.get(key));
            assertEquals(Arrays.asList(row, row), table.multiGet(Arrays.asList(key, key)));
            try (TableProjection projection =
                    table.projectByNames(Collections.singletonList("payload"))) {
                assertEquals(Collections.singletonList(row.get(1)), projection.get(key));
                assertEquals(
                        Arrays.asList(
                                Collections.singletonList(row.get(1)),
                                Collections.singletonList(row.get(1))),
                        projection.multiGet(Arrays.asList(key, key)));
            }
        }
    }

    @Test
    void tableDirectDefaultKeepsLargeOwnedAndBorrowedRowsIndependent() throws Exception {
        Path dataDir = Files.createTempDirectory("cobble-java-table-direct-owned-");
        Config config = new Config().addVolume(dataDir.toString()).numColumns(1).totalBuckets(1);
        TableSchema schema =
                new TableSchema(
                        Arrays.asList(
                                new DataField(1, "id", LogicalTypes.int64()),
                                new DataField(2, "payload", LogicalTypes.binary()),
                                new DataField(
                                        3,
                                        "nested",
                                        LogicalTypes.struct(
                                                new RecordType(
                                                        Collections.singletonList(
                                                                new DataField(
                                                                        4,
                                                                        "blob",
                                                                        LogicalTypes.binary())))))),
                        Collections.singletonList(1L),
                        Collections.singletonList(1L));
        List<Value> first =
                Arrays.asList(
                        Value.int64(1),
                        Value.binary(largeValueBytes("first", 1, 5000)),
                        Value.struct(
                                Collections.singletonList(
                                        Value.binary(largeValueBytes("nested-first", 1, 5000)))));
        List<Value> second =
                Arrays.asList(
                        Value.int64(2),
                        Value.binary(largeValueBytes("second", 2, 6000)),
                        Value.struct(
                                Collections.singletonList(
                                        Value.binary(largeValueBytes("nested-second", 2, 6000)))));
        try (Db db = Db.open(config);
                Table table = Table.create(db, "large", schema)) {
            table.put(first);
            table.put(second);
            TableKey firstKey = table.keyBuilder().push(first.get(0)).build();
            TableKey secondKey = table.keyBuilder().push(second.get(0)).build();
            List<Value> retained = table.get(firstKey);
            assertEquals(second, table.get(secondKey));
            assertEquals(first, retained);
            assertEquals(
                    Arrays.asList(first, second, first, null),
                    table.multiGet(
                            Arrays.asList(
                                    firstKey,
                                    secondKey,
                                    firstKey,
                                    table.keyBuilder().push(Value.int64(99)).build())));
            try (TableProjection projection =
                    table.projectByNames(Arrays.asList("nested", "payload"))) {
                assertEquals(Arrays.asList(first.get(2), first.get(1)), projection.get(firstKey));
                assertEquals(
                        Arrays.asList(
                                Arrays.asList(first.get(2), first.get(1)),
                                Arrays.asList(second.get(2), second.get(1))),
                        projection.multiGet(Arrays.asList(firstKey, secondKey)));
            }
            ByteBuffer keyBuffer = ByteBuffer.allocateDirect(128);
            try (DirectTableRow borrowedFirst = table.getDirect(firstKey, keyBuffer);
                    DirectTableRow borrowedSecond = table.getDirect(secondKey, keyBuffer)) {
                assertEquals(first, borrowedFirst.values());
                assertEquals(second, borrowedSecond.values());
            }
            CompletableFuture<Void> left =
                    CompletableFuture.runAsync(
                            () -> {
                                for (int i = 0; i < 20; i++) {
                                    assertEquals(first, table.get(firstKey));
                                    assertEquals(
                                            Arrays.asList(first, second),
                                            table.multiGet(Arrays.asList(firstKey, secondKey)));
                                }
                            });
            CompletableFuture<Void> right =
                    CompletableFuture.runAsync(
                            () -> {
                                for (int i = 0; i < 20; i++) {
                                    assertEquals(second, table.get(secondKey));
                                    assertEquals(
                                            Arrays.asList(second, first),
                                            table.multiGet(Arrays.asList(secondKey, firstKey)));
                                }
                            });
            CompletableFuture.allOf(left, right).get();
            assertEquals(first, retained);
        }
    }

    @Test
    void tableSnapshotCommitterCoordinatesInterleavedAndBatchSnapshots() throws Exception {
        Path dataDir = Files.createTempDirectory("cobble-java-table-snapshot-committer-");
        Config config = new Config().addVolume(dataDir.toString()).totalBuckets(4);
        Path configPath = writeConfigFile(dataDir, config);
        ShardSnapshot shardA = tableShardSnapshot("table-shard-a", 1L, 0, 1);
        ShardSnapshot shardB = tableShardSnapshot("table-shard-b", 2L, 2, 3);
        String reportJson = new Gson().toJson(shardA);
        assertFalse(reportJson.contains("\"column_family_ids\""));
        assertTrue(reportJson.contains("\"_binding_precision_probe\":9007199254740993"));
        ShardSnapshot jsonRoundTripped = ShardSnapshot.fromJson(new Gson().toJson(shardA));
        assertTrue(
                jsonRoundTripped
                        .columnFamilies
                        .get("default")
                        .options
                        .metadata
                        .contains("\"_binding_precision_probe\":9007199254740993"));
        ByteArrayOutputStream serialized = new ByteArrayOutputStream();
        try (ObjectOutputStream output = new ObjectOutputStream(serialized)) {
            output.writeObject(shardA);
        }
        ShardSnapshot serializableRoundTripped;
        try (ObjectInputStream input =
                new ObjectInputStream(new ByteArrayInputStream(serialized.toByteArray()))) {
            serializableRoundTripped = (ShardSnapshot) input.readObject();
        }
        assertTrue(
                serializableRoundTripped
                        .columnFamilies
                        .get("default")
                        .options
                        .metadata
                        .contains("\"_binding_precision_probe\":9007199254740993"));

        TableSnapshotCommitter committer = TableSnapshotCommitter.open(config, 4, 2);
        assertNull(committer.submit(10L, shardA));
        assertNull(committer.submit(11L, shardA));
        GlobalSnapshot interleaved = committer.submit(11L, shardB);
        assertNotNull(interleaved);
        assertNotEquals(11L, interleaved.id);
        assertNull(committer.submit(10L, shardB));
        assertNull(committer.submit(11L, shardA));

        GlobalSnapshot batch = committer.commitBatch(20L, Arrays.asList(shardB, shardA));
        assertNotNull(batch);
        assertTrue(batch.id > interleaved.id);
        assertNull(committer.commitBatch(20L, Arrays.asList(shardA, shardB)));
        committer.close();
        assertTrue(committer.isDisposed());
        assertThrows(IllegalStateException.class, () -> committer.submit(21L, shardA));

        try (TableSnapshotCommitter reopened =
                TableSnapshotCommitter.open(configPath.toString(), 4, 2)) {
            GlobalSnapshot nextSession = reopened.commitBatch(1L, Arrays.asList(shardA, shardB));
            assertNotNull(nextSession);
            assertTrue(nextSession.id > batch.id);
            assertNotEquals(1L, nextSession.id);
        }
    }

    @Test
    void tableApiUsesLocalCodecsAndRawJniRows() throws Exception {
        Path dataDir = Files.createTempDirectory("cobble-java-table-");
        Config config = new Config().addVolume(dataDir.toString()).numColumns(1).totalBuckets(8);
        Config.VolumeDescriptor walVolume = new Config.VolumeDescriptor();
        walVolume.baseDir = dataDir.resolve("wal").toString();
        walVolume.kinds = Collections.singletonList(Config.VolumeUsageKind.WAL);
        config.addVolume(walVolume);
        config.ttlEnabled = true;
        config.defaultTtlSeconds = null;
        config.timeProvider = Config.TimeProviderKind.MANUAL;
        config.walEnabled = true;
        TableSchema schema =
                new TableSchema(
                        Arrays.asList(
                                new DataField(1, "tenant", LogicalTypes.string()),
                                new DataField(2, "id", LogicalTypes.int64()),
                                new DataField(3, "payload", LogicalTypes.binary()),
                                new DataField(
                                        4,
                                        "nested",
                                        LogicalTypes.struct(
                                                new RecordType(
                                                        Collections.singletonList(
                                                                new DataField(
                                                                        5,
                                                                        "blob",
                                                                        LogicalTypes.binary()
                                                                                .nullable()))))),
                                new DataField(6, "note", LogicalTypes.string().nullable())),
                        Arrays.asList(1L, 2L),
                        Collections.singletonList(1L));
        List<Value> row1 =
                Arrays.asList(
                        Value.string("tenant-a"),
                        Value.int64(1),
                        Value.binary(new byte[] {1, 2, 3}),
                        Value.struct(Collections.singletonList(Value.binary(new byte[] {4, 5}))),
                        Value.nullValue());
        List<Value> row2 =
                Arrays.asList(
                        Value.string("tenant-a"),
                        Value.int64(2),
                        Value.binary(new byte[] {6, 7}),
                        Value.struct(Collections.singletonList(Value.nullValue())),
                        Value.string("second"));
        List<Value> row3 =
                Arrays.asList(
                        Value.string("tenant-a"),
                        Value.int64(3),
                        Value.binary(new byte[] {8, 9}),
                        Value.struct(Collections.singletonList(Value.binary(new byte[] {10}))),
                        Value.string("direct"));
        List<Value> durableRow =
                Arrays.asList(
                        Value.string("tenant-a"),
                        Value.int64(7),
                        Value.binary(new byte[] {14}),
                        Value.struct(Collections.singletonList(Value.nullValue())),
                        Value.string("cleared-ttl"));
        String dbId;
        try (Db db = Db.open(config);
                Table table = Table.create(db, "events", schema);
                Table reopened = Table.open(db, "events")) {
            dbId = db.id();
            assertEquals(schema, reopened.schema());
            assertThrows(
                    IllegalArgumentException.class,
                    () -> table.keyBuilder().push(Value.string("tenant-a")).build());
            TableKey key1 = table.keyBuilder().push(row1.get(0)).push(row1.get(1)).build();
            TableKey key2 = table.keyBuilder().push(row2.get(0)).push(row2.get(1)).build();
            TableKey key3 = table.keyBuilder().push(row3.get(0)).push(row3.get(1)).build();
            TableKey missing =
                    table.keyBuilder().push(Value.string("tenant-a")).push(Value.int64(99)).build();
            table.put(row1);
            table.put(row2);

            ByteBuffer directKey = ByteBuffer.allocateDirect(256);
            ByteBuffer directRow = ByteBuffer.allocateDirect(512);
            table.putDirect(row3, directKey, directRow);
            assertEquals(row1, table.get(key1));
            assertEquals(
                    Arrays.asList(row2, row1, row2, null),
                    table.multiGet(Arrays.asList(key2, key1, key2, missing)));
            assertEquals(key1.bucket(), key2.bucket());
            TableKey reopenedKey1 =
                    reopened.keyBuilder().push(row1.get(0)).push(row1.get(1)).build();
            assertEquals(row1, reopened.get(reopenedKey1));

            List<List<Value>> scanned = new ArrayList<List<Value>>();
            try (TableScanCursor cursor = table.scanBounds(key1.bucket(), key1, missing)) {
                for (List<Value> row : cursor) scanned.add(row);
            }
            assertEquals(Arrays.asList(row1, row2, row3), scanned);
            assertEquals(row1, scanned.get(0));

            try (DirectTableRow direct = table.getDirect(key3, directKey)) {
                assertNotNull(direct);
                assertEquals(row3, direct.values());
            }
            try (DirectTableRow first = table.getDirect(key1, directKey);
                    DirectTableRow second = table.getDirect(key3, directKey)) {
                assertEquals(row1, first.values());
                assertEquals(row3, second.values());
            }

            Table detached = Table.open(db, "events");
            TableProjection detachedProjection =
                    detached.projectByNames(Collections.singletonList("payload"));
            TableScanCursor detachedScan = detached.scan(key1.bucket());
            detached.close();
            try {
                assertEquals(Collections.singletonList(row1.get(2)), detachedProjection.get(key1));
                assertEquals(row1, detachedScan.nextRow());
                assertNotNull(db.currentSchema());
            } finally {
                detachedProjection.close();
                detachedScan.close();
            }

            try (TableProjection projection =
                    table.projectByNames(Arrays.asList("note", "tenant", "payload"))) {
                List<Value> projected1 = Arrays.asList(row1.get(4), row1.get(0), row1.get(2));
                List<Value> projected2 = Arrays.asList(row2.get(4), row2.get(0), row2.get(2));
                assertEquals(projected1, projection.get(key1));
                TableReadEntry<List<Value>> entry = projection.getEntry(key1);
                assertEquals(projected1, entry.value());
                assertTrue(entry.countsPhysicalEntry());
                assertTrue(entry.physicalBytes() > 0L);
                assertNull(projection.getEntry(missing));
                assertEquals(
                        Arrays.asList(projected2, projected1, projected2, null),
                        projection.multiGet(Arrays.asList(key2, key1, key2, missing)));
                List<List<Value>> projectedScan = new ArrayList<List<Value>>();
                try (TableScanCursor cursor = projection.scanBounds(key1.bucket(), key1, missing)) {
                    for (List<Value> row : cursor) projectedScan.add(row);
                }
                assertEquals(
                        Arrays.asList(
                                projected1,
                                projected2,
                                Arrays.asList(row3.get(4), row3.get(0), row3.get(2))),
                        projectedScan);
            }
            try (TableProjection keyProjection =
                            table.projectByNames(Collections.singletonList("id"));
                    TableProjection valueProjection =
                            table.projectByNames(Collections.singletonList("nested"))) {
                assertEquals(Collections.singletonList(row1.get(1)), keyProjection.get(key1));
                assertNull(keyProjection.get(missing));
                List<List<Value>> keyScan = new ArrayList<List<Value>>();
                try (TableScanCursor cursor =
                        keyProjection.scanBounds(key1.bucket(), key1, missing)) {
                    for (List<Value> row : cursor) keyScan.add(row);
                }
                assertEquals(
                        Arrays.asList(
                                Collections.singletonList(row1.get(1)),
                                Collections.singletonList(row2.get(1)),
                                Collections.singletonList(row3.get(1))),
                        keyScan);
                assertEquals(Collections.singletonList(row2.get(3)), valueProjection.get(key2));
                List<List<Value>> valueScan = new ArrayList<List<Value>>();
                try (TableScanCursor cursor =
                        valueProjection.scanBounds(key1.bucket(), key1, missing)) {
                    for (List<Value> row : cursor) valueScan.add(row);
                }
                assertEquals(
                        Arrays.asList(
                                Collections.singletonList(row1.get(3)),
                                Collections.singletonList(row2.get(3)),
                                Collections.singletonList(row3.get(3))),
                        valueScan);
            }
            assertThrows(
                    IllegalArgumentException.class,
                    () -> table.projectByNames(Collections.emptyList()));
            assertThrows(
                    IllegalArgumentException.class,
                    () -> table.projectByNames(Arrays.asList("tenant", "tenant")));
            assertThrows(
                    IllegalArgumentException.class,
                    () -> table.projectByNames(Collections.singletonList("missing")));

            List<Value> defaultRow =
                    Arrays.asList(
                            Value.string("tenant-a"),
                            Value.int64(4),
                            Value.binary(new byte[] {11}),
                            Value.struct(Collections.singletonList(Value.nullValue())),
                            Value.string("default"));
            List<Value> ttlRow =
                    Arrays.asList(
                            Value.string("tenant-a"),
                            Value.int64(5),
                            Value.binary(new byte[] {12}),
                            Value.struct(Collections.singletonList(Value.nullValue())),
                            Value.string("ttl"));
            List<Value> directTtlRow =
                    Arrays.asList(
                            Value.string("tenant-a"),
                            Value.int64(6),
                            Value.binary(new byte[] {13}),
                            Value.struct(Collections.singletonList(Value.nullValue())),
                            Value.string("direct-ttl"));
            table.put(defaultRow);
            try (WriteOptions options =
                    new WriteOptions().ttlSeconds(10).columnFamily("default").awaitDurable(false)) {
                table.put(ttlRow, options);
                table.putDirect(directTtlRow, directKey, directRow, options);
                options.clearTtl();
                options.awaitDurable(true);
                table.put(durableRow, options);
            }
            try (WriteOptions closedOptions = new WriteOptions()) {
                closedOptions.close();
                assertThrows(
                        IllegalStateException.class, () -> table.put(defaultRow, closedOptions));
                assertThrows(
                        IllegalStateException.class,
                        () -> table.putDirect(defaultRow, directKey, directRow, closedOptions));
            }
            db.setTime(11);
            assertEquals(
                    defaultRow,
                    table.get(
                            table.keyBuilder()
                                    .push(defaultRow.get(0))
                                    .push(defaultRow.get(1))
                                    .build()));
            assertNull(
                    table.get(table.keyBuilder().push(ttlRow.get(0)).push(ttlRow.get(1)).build()));
            assertNull(
                    table.get(
                            table.keyBuilder()
                                    .push(directTtlRow.get(0))
                                    .push(directTtlRow.get(1))
                                    .build()));
            assertEquals(
                    durableRow,
                    table.get(
                            table.keyBuilder()
                                    .push(durableRow.get(0))
                                    .push(durableRow.get(1))
                                    .build()));

            String originalOptionsJson = nativeTableOptions(db, "events");
            try (TableProjection staleProjection =
                            table.projectByNames(Collections.singletonList("payload"));
                    TableScanCursor oldCursor = table.scanBounds(key1.bucket(), key1, missing)) {
                db.updateSchema().addColumn("metrics", 0, null, null).commit();
                assertFalse(table.refreshSchema());
                assertEquals(row1, table.get(key1));

                db.updateSchema()
                        .setColumnFamilyOptions("events", ColumnFamilyOptions.defaults())
                        .commit();
                assertThrows(IllegalStateException.class, () -> table.get(key1));
                assertThrows(IllegalArgumentException.class, table::refreshSchema);
                installColumnFamilyOptions(db, "events", originalOptionsJson);
                assertEquals(row1, table.get(key1));
                assertFalse(table.refreshSchema());

                List<DataField> refreshedFields = new ArrayList<DataField>(schema.fields());
                refreshedFields.set(2, new DataField(3, "content", LogicalTypes.binary()));
                TableSchema refreshedSchema =
                        new TableSchema(refreshedFields, schema.primaryKey(), schema.bucketKey());
                String refreshedOptionsJson;
                try (Table refreshSource = Table.create(db, "events-refresh", refreshedSchema)) {
                    refreshedOptionsJson = nativeTableOptions(db, "events-refresh");
                }
                installColumnFamilyOptions(db, "events", refreshedOptionsJson);
                assertThrows(IllegalStateException.class, () -> table.get(key1));
                assertThrows(
                        IllegalStateException.class,
                        () -> table.multiGet(Arrays.asList(key1, key2)));
                assertThrows(IllegalStateException.class, () -> table.getDirect(key1, directKey));
                assertThrows(IllegalStateException.class, () -> table.scan(key1.bucket()));
                assertThrows(IllegalStateException.class, () -> table.put(row1));
                assertThrows(
                        IllegalStateException.class,
                        () -> table.putDirect(row1, directKey, directRow));
                assertThrows(IllegalStateException.class, () -> table.delete(key1));
                assertThrows(
                        IllegalStateException.class,
                        () -> table.deleteBatch(Arrays.asList(key1, key2)));
                assertThrows(IllegalStateException.class, () -> staleProjection.get(key1));
                assertEquals(row1, oldCursor.nextRow());

                assertTrue(table.refreshSchema());
                assertEquals(refreshedSchema, table.schema());
                TableKey refreshedKey1 =
                        table.keyBuilder().push(row1.get(0)).push(row1.get(1)).build();
                assertEquals(row1, table.get(refreshedKey1));
                assertEquals(row2, oldCursor.nextRow());
                assertThrows(IllegalStateException.class, () -> staleProjection.get(key1));
                try (TableProjection refreshedProjection =
                        table.projectByNames(Arrays.asList("content", "tenant"))) {
                    assertEquals(
                            Arrays.asList(row1.get(2), row1.get(0)),
                            refreshedProjection.get(refreshedKey1));
                }
                assertFalse(table.refreshSchema());
                installColumnFamilyOptions(db, "events", originalOptionsJson);
                assertTrue(table.refreshSchema());
                assertEquals(schema, table.schema());
            }

            table.delete(key1);
            assertNull(table.get(key1));
            table.deleteBatch(Arrays.asList(key2, key3, key2));
            assertNull(table.get(key2));
            assertNull(table.get(key3));

            TableSchema keySchema =
                    new TableSchema(
                            Arrays.asList(
                                    new DataField(11, "tenant", LogicalTypes.int64()),
                                    new DataField(12, "key", LogicalTypes.binary())),
                            Arrays.asList(11L, 12L),
                            Collections.singletonList(11L));
            try (Table keys = Table.create(db, "keys", keySchema)) {
                List<Value> keyOnly = Arrays.asList(Value.int64(1), Value.binary(new byte[] {7}));
                List<Value> secondKeyOnly =
                        Arrays.asList(Value.int64(1), Value.binary(new byte[] {8}));
                TableKey key = keys.keyBuilder().push(keyOnly.get(0)).push(keyOnly.get(1)).build();
                TableKey secondKey =
                        keys.keyBuilder()
                                .push(secondKeyOnly.get(0))
                                .push(secondKeyOnly.get(1))
                                .build();
                keys.putValues(key, Collections.emptyList());
                keys.put(secondKeyOnly);
                assertEquals(keyOnly, keys.get(key));
                assertEquals(Collections.emptyList(), keys.getValues(key));
                TableKey missingKey =
                        keys.keyBuilder()
                                .push(Value.int64(1))
                                .push(Value.binary(new byte[] {9}))
                                .build();
                assertEquals(
                        Arrays.asList(Collections.emptyList(), null, Collections.emptyList()),
                        keys.multiGetValues(Arrays.asList(key, missingKey, key)));
                try (TableScanCursor cursor = keys.scan(key.bucket())) {
                    List<Value> firstScanned = cursor.nextRow();
                    assertEquals(secondKeyOnly, cursor.nextRow());
                    assertNull(cursor.nextRow());
                    assertEquals(keyOnly, firstScanned);
                }
                try (TableProjection keyOnlyProjection =
                        keys.projectByNames(Collections.singletonList("key"))) {
                    assertEquals(
                            Collections.singletonList(keyOnly.get(1)), keyOnlyProjection.get(key));
                    try (TableScanCursor cursor = keyOnlyProjection.scan(key.bucket())) {
                        List<Value> firstProjected = cursor.nextRow();
                        assertEquals(
                                Collections.singletonList(secondKeyOnly.get(1)), cursor.nextRow());
                        assertNull(cursor.nextRow());
                        assertEquals(Collections.singletonList(keyOnly.get(1)), firstProjected);
                    }
                    keys.delete(key);
                    assertNull(keys.get(key));
                    assertNull(keys.getValues(key));
                    assertNull(keyOnlyProjection.get(key));
                    assertEquals(secondKeyOnly, keys.get(secondKey));
                    keys.putValues(key, Collections.emptyList());
                }
            }

            table.put(row2);
            table.put(row3);
            ShardSnapshot snapshot = db.snapshot();
            assertFalse(snapshot.columnFamilies.isEmpty());
            assertTrue(
                    snapshot.columnFamilies
                            .get("events")
                            .options
                            .metadata
                            .contains("cobble-table"));
            try (ReadOnlyDb readOnlyDb = ReadOnlyDb.open(config, snapshot.snapshotId, db.id());
                    ReadOnlyTable readOnly = ReadOnlyTable.open(readOnlyDb, "events")) {
                assertEquals(schema, readOnly.schema());
                TableKey readOnlyKey2 =
                        readOnly.keyBuilder().push(row2.get(0)).push(row2.get(1)).build();
                TableKey readOnlyKey3 =
                        readOnly.keyBuilder().push(row3.get(0)).push(row3.get(1)).build();
                TableKey readOnlyMissing =
                        readOnly.keyBuilder().push(row1.get(0)).push(row1.get(1)).build();
                TableKey readOnlyEnd =
                        readOnly.keyBuilder()
                                .push(Value.string("tenant-a"))
                                .push(Value.int64(99))
                                .build();
                assertEquals(row2, readOnly.get(readOnlyKey2));
                assertNull(readOnly.get(readOnlyMissing));
                ByteBuffer readOnlyDirectKey = ByteBuffer.allocateDirect(256);
                assertNull(readOnly.getDirect(readOnlyMissing, readOnlyDirectKey));
                try (DirectTableRow first = readOnly.getDirect(readOnlyKey2, readOnlyDirectKey);
                        DirectTableRow second =
                                readOnly.getDirect(readOnlyKey3, readOnlyDirectKey)) {
                    assertEquals(row2, first.values());
                    assertEquals(row3, second.values());
                }
                assertEquals(
                        Arrays.asList(row3, row2, row3, null),
                        readOnly.multiGet(
                                Arrays.asList(
                                        readOnlyKey3,
                                        readOnlyKey2,
                                        readOnlyKey3,
                                        readOnlyMissing)));
                CompletableFuture<Void> firstReader =
                        CompletableFuture.runAsync(
                                () -> {
                                    for (int i = 0; i < 20; i++) {
                                        assertEquals(row2, readOnly.get(readOnlyKey2));
                                    }
                                });
                CompletableFuture<Void> secondReader =
                        CompletableFuture.runAsync(
                                () -> {
                                    for (int i = 0; i < 20; i++) {
                                        assertEquals(
                                                Arrays.asList(row3, row2),
                                                readOnly.multiGet(
                                                        Arrays.asList(readOnlyKey3, readOnlyKey2)));
                                    }
                                });
                CompletableFuture.allOf(firstReader, secondReader).get();
                try (TableProjection projection =
                                readOnly.projectByNames(Arrays.asList("payload", "tenant"));
                        TableProjection keyProjection =
                                readOnly.projectByNames(Collections.singletonList("id"));
                        TableProjection valueProjection =
                                readOnly.projectByNames(Collections.singletonList("nested"))) {
                    assertEquals(
                            Arrays.asList(row2.get(2), row2.get(0)), projection.get(readOnlyKey2));
                    assertEquals(
                            Collections.singletonList(row2.get(1)),
                            keyProjection.get(readOnlyKey2));
                    assertEquals(
                            Collections.singletonList(row3.get(3)),
                            valueProjection.get(readOnlyKey3));
                    List<List<Value>> projected = new ArrayList<List<Value>>();
                    try (TableScanCursor cursor =
                            valueProjection.scanBounds(
                                    readOnlyKey2.bucket(), readOnlyKey2, readOnlyKey3)) {
                        for (List<Value> row : cursor) projected.add(row);
                    }
                    assertEquals(
                            Collections.singletonList(Collections.singletonList(row2.get(3))),
                            projected);
                }
                List<List<Value>> rows = new ArrayList<List<Value>>();
                try (TableScanCursor cursor =
                        readOnly.scanBounds(readOnlyKey2.bucket(), readOnlyKey2, readOnlyEnd)) {
                    for (List<Value> row : cursor) rows.add(row);
                }
                assertEquals(Arrays.asList(row2, row3, defaultRow, durableRow), rows);
                DirectTableRow retainedReadOnly =
                        readOnly.getDirect(readOnlyKey2, readOnlyDirectKey);
                readOnly.close();
                try {
                    assertEquals(row2, retainedReadOnly.values());
                } finally {
                    retainedReadOnly.close();
                }
                try (ReadOnlyTable reopenedReadOnly = ReadOnlyTable.open(readOnlyDb, "events")) {
                    assertEquals(
                            row2,
                            reopenedReadOnly.get(
                                    reopenedReadOnly
                                            .keyBuilder()
                                            .push(row2.get(0))
                                            .push(row2.get(1))
                                            .build()));
                }
            }

            try (ReadOnlyDb readOnlyDb = ReadOnlyDb.open(config, snapshot.snapshotId, db.id());
                    ReadOnlyTable keys = ReadOnlyTable.open(readOnlyDb, "keys")) {
                TableKey firstKey =
                        keys.keyBuilder()
                                .push(Value.int64(1))
                                .push(Value.binary(new byte[] {7}))
                                .build();
                try (TableScanCursor cursor = keys.scan(firstKey.bucket())) {
                    List<Value> first = cursor.nextRow();
                    assertNotNull(cursor.nextRow());
                    assertNull(cursor.nextRow());
                    assertEquals(
                            Arrays.asList(Value.int64(1), Value.binary(new byte[] {7})), first);
                }
                try (TableProjection projection =
                                keys.projectByNames(Collections.singletonList("key"));
                        TableScanCursor cursor = projection.scan(firstKey.bucket())) {
                    List<Value> first = cursor.nextRow();
                    assertNotNull(cursor.nextRow());
                    assertNull(cursor.nextRow());
                    assertEquals(Collections.singletonList(Value.binary(new byte[] {7})), first);
                }
            }
        }

        try (Db resumed = Db.resume(config, dbId, RecoveryMode.LATEST_WITH_WAL);
                Table resumedTable = Table.open(resumed, "events")) {
            assertEquals(
                    durableRow,
                    resumedTable.get(
                            resumedTable
                                    .keyBuilder()
                                    .push(durableRow.get(0))
                                    .push(durableRow.get(1))
                                    .build()));
        }
    }

    @Test
    void fileCatalogManagesTableSchemaAndWriterLifecycle() throws Exception {
        Path dataDir = Files.createTempDirectory("cobble-java-file-catalog-");
        Config config = new Config().addVolume(dataDir.toString()).numColumns(1).totalBuckets(1);
        List<String> namespace = Collections.singletonList("analytics");
        TableIdentifier users = new TableIdentifier(namespace, "users");
        TableIdentifier scratch = new TableIdentifier(namespace, "scratch");
        TableSchema initialSchema =
                new TableSchema(
                        Arrays.asList(
                                new DataField(1, "tenant", LogicalTypes.string()),
                                new DataField(2, "id", LogicalTypes.int64()),
                                new DataField(3, "payload", LogicalTypes.binary().nullable())),
                        Arrays.asList(1L, 2L),
                        Collections.singletonList(1L));
        CatalogTable initial;
        try (Catalog catalog = FileCatalog.open(config, "warehouse")) {
            catalog.createNamespace(namespace);
            initial = catalog.createTable(users, initialSchema);
            assertTrue(catalog.tableExists(users));
            assertEquals(Collections.singletonList(users), catalog.listTables(namespace));
            assertEquals(Collections.singletonList(namespace), catalog.listNamespaces());
            assertEquals(initialSchema, catalog.loadTableSchema(users, 0L));
            try (CatalogTable loaded = catalog.loadTable(users)) {
                assertEquals(initial.catalogSchemaId(), loaded.catalogSchemaId());
                assertEquals(initial.schema(), loaded.schema());
            }

            try (CatalogTable createdScratch = catalog.createTable(scratch, initialSchema)) {
                try (CatalogTable renamedScratch = catalog.renameTable(scratch, "scratch_old")) {
                    assertEquals("scratch_old", renamedScratch.identifier().name());
                    catalog.dropTable(renamedScratch.identifier());
                    assertFalse(catalog.tableExists(renamedScratch.identifier()));
                }
            }
        }

        List<Value> row =
                Arrays.asList(
                        Value.string("tenant-a"), Value.int64(7L), Value.binary(new byte[] {4, 5}));
        try (Db db = Db.open(config);
                Table writer = initial.materializeTable(db)) {
            assertEquals(initialSchema, writer.schema());
            writer.put(row);
            TableKey key = writer.keyBuilder().push(row.get(0)).push(row.get(1)).build();
            try (TableProjection staleProjection =
                    writer.projectByNames(Collections.singletonList("payload"))) {
                CatalogTable evolved;
                try (Catalog catalog = FileCatalog.open(config, "warehouse")) {
                    assertThrows(
                            IllegalStateException.class,
                            () ->
                                    catalog.evolveSchema(
                                            users,
                                            Collections.singletonList(
                                                    TableSchemaChange.dropField("tenant"))));
                    try (CatalogTable unchanged = catalog.loadTable(users)) {
                        assertEquals(0L, unchanged.catalogSchemaId());
                    }
                    try (CatalogTable added =
                            catalog.evolveSchema(
                                    users,
                                    Collections.singletonList(
                                            TableSchemaChange.addField(
                                                    "note", LogicalTypes.string().nullable())))) {
                        assertEquals(1L, added.catalogSchemaId());
                        assertTrue(added.refreshWriter(writer));
                        assertEquals(
                                Arrays.asList(
                                        row.get(0), row.get(1), row.get(2), Value.nullValue()),
                                writer.get(
                                        writer.keyBuilder()
                                                .push(row.get(0))
                                                .push(row.get(1))
                                                .build()));
                    }
                    try (CatalogTable renamed =
                            catalog.evolveSchema(
                                    users,
                                    Collections.singletonList(
                                            TableSchemaChange.renameField("payload", "content")))) {
                        assertEquals(2L, renamed.catalogSchemaId());
                        assertTrue(renamed.refreshWriter(writer));
                    }
                    evolved =
                            catalog.evolveSchema(
                                    users,
                                    Collections.singletonList(TableSchemaChange.dropField("note")));
                    assertEquals(3L, evolved.catalogSchemaId());
                }

                assertTrue(evolved.refreshWriter(writer));
                assertFalse(evolved.refreshWriter(writer));
                assertEquals(evolved.schema(), writer.schema());
                TableKey refreshedKey =
                        writer.keyBuilder().push(row.get(0)).push(row.get(1)).build();
                assertEquals(row, writer.get(refreshedKey));
                assertThrows(IllegalStateException.class, () -> staleProjection.get(key));

                TableSchema unrelatedSchema =
                        new TableSchema(
                                Arrays.asList(
                                        new DataField(11, "tenant", LogicalTypes.string()),
                                        new DataField(12, "id", LogicalTypes.int64()),
                                        new DataField(
                                                13, "payload", LogicalTypes.binary().nullable())),
                                Arrays.asList(11L, 12L),
                                Collections.singletonList(11L));
                try (Table unrelated = Table.create(db, "unrelated", unrelatedSchema)) {
                    assertThrows(
                            IllegalStateException.class, () -> evolved.refreshWriter(unrelated));
                    assertEquals(unrelatedSchema, unrelated.schema());
                }

                assertThrows(IllegalStateException.class, () -> initial.refreshWriter(writer));
                assertEquals(evolved.schema(), writer.schema());
                evolved.close();
            }
        } finally {
            initial.close();
        }

        try (Catalog catalog = FileCatalog.open(config, "warehouse")) {
            catalog.dropTable(users);
            catalog.dropNamespace(namespace);
            assertTrue(catalog.listNamespaces().isEmpty());
        }
    }

    @Test
    void tableBuiltinTransformsSurviveJavaRecoveryPaths() throws Exception {
        Path dataDir = Files.createTempDirectory("cobble-java-table-transform-recovery-");
        Config config = new Config().addVolume(dataDir.toString()).numColumns(1).totalBuckets(1);
        config.volumes.get(0).accessId = "portable-plan-access-marker";
        config.volumes.get(0).secretKey = "portable-plan-secret-marker";
        config.l0FileLimit = Integer.MAX_VALUE;
        config.reader = new Config.ReaderConfigEntry();
        config.reader.reloadToleranceSeconds = 0L;
        List<String> namespace = Collections.singletonList("analytics");
        TableIdentifier scores = new TableIdentifier(namespace, "scores");
        TableSchema initialSchema =
                new TableSchema(
                        Arrays.asList(
                                new DataField(1, "tenant", LogicalTypes.string()),
                                new DataField(2, "id", LogicalTypes.int64()),
                                new DataField(3, "score", LogicalTypes.int8())),
                        Arrays.asList(1L, 2L),
                        Collections.singletonList(1L));
        List<Value> oldRow =
                Arrays.asList(Value.string("tenant-a"), Value.int64(7L), Value.int8((byte) 42));
        List<Value> widenedRow =
                Arrays.asList(Value.string("tenant-a"), Value.int64(7L), Value.int64(42L));
        List<Value> newestRow =
                Arrays.asList(Value.string("tenant-a"), Value.int64(7L), Value.int64(43L));

        CatalogTable evolved;
        String physicalName;
        String sourceDbId;
        ShardSnapshot evolvedSnapshot;
        GlobalSnapshot initialGlobalSnapshot;
        GlobalSnapshot globalSnapshot;
        TableWritePlan portablePlan;
        TableScanPlan readerPlan;
        String ownedDbId = "bucket-0";
        ShardSnapshot ownedSnapshot;
        ShardSnapshot portableSnapshot;
        try (FileCatalog catalog = FileCatalog.open(config, "warehouse");
                Db db = Db.open(config)) {
            catalog.createNamespace(namespace);
            try (CatalogTable initial = catalog.createTable(scores, initialSchema);
                    Table writer = initial.materializeTable(db)) {
                physicalName = writer.name();
                sourceDbId = db.id();
                portablePlan = initial.newWriteBuilder().totalBuckets(1).build();
                ByteArrayOutputStream serializedPlan = new ByteArrayOutputStream();
                try (ObjectOutputStream output = new ObjectOutputStream(serializedPlan)) {
                    output.writeObject(portablePlan);
                }
                String serializedContent = serializedPlan.toString(StandardCharsets.ISO_8859_1);
                assertFalse(serializedContent.contains("\"auth_source\""));
                assertFalse(serializedContent.contains("portable-plan-access-marker"));
                assertFalse(serializedContent.contains("portable-plan-secret-marker"));
                try (ObjectInputStream input =
                        new ObjectInputStream(
                                new ByteArrayInputStream(serializedPlan.toByteArray()))) {
                    portablePlan = (TableWritePlan) input.readObject();
                }
                GlobalSnapshot ownedGlobal;
                Table owned = initial.writerBuilder(config).bucket(0).open();
                try (TableSnapshotCommitter committer = initial.snapshotCommitter(config, 2)) {
                    owned.put(oldRow);
                    PendingSnapshot<ShardSnapshot> pendingSnapshot = owned.startAsyncSnapshot();
                    ownedSnapshot = awaitSnapshot(pendingSnapshot.future());
                    assertEquals(pendingSnapshot.snapshotId(), ownedSnapshot.snapshotId);
                    ShardSnapshot loadedSnapshot =
                            owned.getShardSnapshot(pendingSnapshot.snapshotId());
                    assertEquals(ownedSnapshot.snapshotId, loadedSnapshot.snapshotId);
                    assertEquals(ownedSnapshot.manifestPath, loadedSnapshot.manifestPath);
                    assertEquals(ownedSnapshot.schemaId, loadedSnapshot.schemaId);
                    ShardSnapshot synchronousSnapshot = owned.snapshot();
                    assertTrue(synchronousSnapshot.snapshotId > ownedSnapshot.snapshotId);
                    assertThrows(IllegalArgumentException.class, () -> owned.getShardSnapshot(-1L));
                    ownedGlobal = committer.submit(1L, ownedSnapshot);
                    assertNotNull(ownedGlobal);
                } finally {
                    owned.close();
                }
                assertThrows(IllegalStateException.class, owned::startAsyncSnapshot);
                try (Table resumed =
                                initial.writerBuilder(config)
                                        .bucket(0)
                                        .resumeFromSnapshot(ownedSnapshot.snapshotId);
                        TableSnapshotCommitter committer = initial.snapshotCommitter(config, 2);
                        TableReader current =
                                initial.readerBuilder(config).currentGlobalSnapshot().open();
                        TableReader fixed =
                                initial.readerBuilder(config)
                                        .globalSnapshot(ownedGlobal.id)
                                        .open()) {
                    TableKey ownedKey =
                            resumed.keyBuilder().push(oldRow.get(0)).push(oldRow.get(1)).build();
                    assertEquals(oldRow, resumed.get(ownedKey));
                    assertEquals(oldRow, current.get(ownedKey));
                    assertEquals(oldRow, fixed.get(ownedKey));
                    List<Value> ownedNewRow =
                            Arrays.asList(
                                    Value.string("tenant-a"),
                                    Value.int64(7L),
                                    Value.int8((byte) 43));
                    resumed.put(ownedNewRow);
                    GlobalSnapshot ownedNewGlobal = committer.submit(2L, resumed.snapshot());
                    assertNotNull(ownedNewGlobal);
                    assertEquals(ownedNewRow, current.get(ownedKey));
                    assertEquals(oldRow, fixed.get(ownedKey));
                }
                try (Table atSnapshot =
                        initial.writerBuilder(config)
                                .bucket(0)
                                .resumeFromSnapshot(ownedSnapshot.snapshotId)) {
                    assertEquals(
                            oldRow,
                            atSnapshot.get(
                                    atSnapshot
                                            .keyBuilder()
                                            .push(oldRow.get(0))
                                            .push(oldRow.get(1))
                                            .build()));
                }
                try (Table resumedAtSnapshot =
                        initial.writerBuilder(config)
                                .bucket(0)
                                .resumeFromSnapshot(ownedSnapshot.snapshotId)) {
                    assertEquals(
                            oldRow,
                            resumedAtSnapshot.get(
                                    resumedAtSnapshot
                                            .keyBuilder()
                                            .push(oldRow.get(0))
                                            .push(oldRow.get(1))
                                            .build()));
                }
                try (Table baselineWriter = initial.writerBuilder(config).bucket(0).open()) {
                    baselineWriter.put(oldRow);
                    assertEquals(
                            oldRow,
                            baselineWriter.get(
                                    baselineWriter
                                            .keyBuilder()
                                            .push(oldRow.get(0))
                                            .push(oldRow.get(1))
                                            .build()));
                }
                TableWriterBuilder closedBuilder = initial.writerBuilder(config).bucket(0);
                try (Table survivesCatalogClose =
                                initial.writerBuilder(config)
                                        .bucket(0)
                                        .resumeFromSnapshot(ownedSnapshot.snapshotId);
                        TableReader readerSurvivesCatalogClose =
                                initial.readerBuilder(config).currentGlobalSnapshot().open()) {
                    initial.close();
                    assertNotNull(
                            survivesCatalogClose.get(
                                    survivesCatalogClose
                                            .keyBuilder()
                                            .push(oldRow.get(0))
                                            .push(oldRow.get(1))
                                            .build()));
                    assertNotNull(
                            readerSurvivesCatalogClose.get(
                                    readerSurvivesCatalogClose
                                            .keyBuilder()
                                            .push(oldRow.get(0))
                                            .push(oldRow.get(1))
                                            .build()));
                    assertThrows(IllegalStateException.class, closedBuilder::open);
                }
                writer.put(oldRow);
                ShardSnapshot beforeEvolution = db.snapshot();
                assertTrue(db.retainSnapshot(beforeEvolution.snapshotId));
                assertTrue(beforeEvolution.dataSizeBytes > 0L);
                try (DbCoordinator coordinator = DbCoordinator.open(config)) {
                    initialGlobalSnapshot =
                            coordinator.materializeGlobalSnapshot(
                                    1,
                                    beforeEvolution.snapshotId,
                                    Collections.singletonList(beforeEvolution));
                }

                evolved =
                        catalog.evolveSchema(
                                scores,
                                Collections.singletonList(
                                        TableSchemaChange.alterFieldType(
                                                "score", LogicalTypes.int64())));
                assertTrue(evolved.refreshWriter(writer));
                assertEquals(
                        widenedRow,
                        writer.get(
                                writer.keyBuilder()
                                        .push(oldRow.get(0))
                                        .push(oldRow.get(1))
                                        .build()));
                TableReader latest = TableReader.openCurrent(config, physicalName);
                TableReader fixed =
                        TableReader.open(config, physicalName, initialGlobalSnapshot.id);
                TableKey oldKey =
                        latest.keyBuilder().push(oldRow.get(0)).push(oldRow.get(1)).build();
                TableProjection oldProjection =
                        latest.projectByNames(Collections.singletonList("score"));
                TableScanCursor oldScan = latest.scan(oldKey.bucket());
                TableScanCursor oldProjectionScan = oldProjection.scan(oldKey.bucket());
                ByteBuffer readerDirectKey = ByteBuffer.allocateDirect(256);
                DirectTableRow retainedDirect = null;
                try {
                    // The catalog is already widened, but CURRENT still selects the old snapshot.
                    assertEquals(
                            LogicalTypes.int8(), latest.schema().fields().get(2).logicalType());
                    TableScanPlan oldPlan = latest.scanPlan();
                    assertEquals(initialGlobalSnapshot.id, oldPlan.snapshotId());
                    assertEquals(initialGlobalSnapshot.id, fixed.scanPlan().snapshotId());
                    assertEquals(oldRow, latest.get(oldKey));
                    assertEquals(
                            oldRow,
                            fixed.get(
                                    fixed.keyBuilder()
                                            .push(oldRow.get(0))
                                            .push(oldRow.get(1))
                                            .build()));

                    evolvedSnapshot = db.snapshot();
                    assertTrue(db.retainSnapshot(evolvedSnapshot.snapshotId));
                    assertTrue(evolvedSnapshot.snapshotId > beforeEvolution.snapshotId);
                    assertTrue(evolvedSnapshot.dataSizeBytes > 0L);
                    try (DbCoordinator coordinator = DbCoordinator.open(config)) {
                        globalSnapshot =
                                coordinator.materializeGlobalSnapshot(
                                        1,
                                        evolvedSnapshot.snapshotId,
                                        Collections.singletonList(evolvedSnapshot));
                    }

                    readerPlan = latest.scanPlan();
                    assertEquals(globalSnapshot.id, readerPlan.snapshotId());
                    assertEquals(
                            LogicalTypes.int64(),
                            readerPlan.schema().fields().get(2).logicalType());
                    assertEquals(initialGlobalSnapshot.id, oldPlan.snapshotId());
                    assertEquals(
                            LogicalTypes.int8(), oldPlan.schema().fields().get(2).logicalType());
                    assertEquals(initialGlobalSnapshot.id, fixed.scanPlan().snapshotId());
                    assertEquals(widenedRow, latest.get(oldKey));
                    assertEquals(
                            LogicalTypes.int64(), latest.schema().fields().get(2).logicalType());
                    assertEquals(
                            Arrays.asList(widenedRow, widenedRow),
                            latest.multiGet(Arrays.asList(oldKey, oldKey)));
                    try (DirectTableRow latestDirect = latest.getDirect(oldKey, readerDirectKey);
                            DirectTableRow fixedDirect =
                                    fixed.getDirect(
                                            fixed.keyBuilder()
                                                    .push(oldRow.get(0))
                                                    .push(oldRow.get(1))
                                                    .build(),
                                            readerDirectKey)) {
                        assertEquals(widenedRow, latestDirect.values());
                        assertEquals(oldRow, fixedDirect.values());
                    }
                    retainedDirect = latest.getDirect(oldKey, readerDirectKey);
                    assertEquals(widenedRow, retainedDirect.values());
                    assertFalse(fixed.refresh());
                    assertEquals(
                            oldRow,
                            fixed.get(
                                    fixed.keyBuilder()
                                            .push(oldRow.get(0))
                                            .push(oldRow.get(1))
                                            .build()));

                    writer.put(newestRow);
                    ShardSnapshot newestSnapshot = db.snapshot();
                    try (DbCoordinator coordinator = DbCoordinator.open(config)) {
                        coordinator.materializeGlobalSnapshot(
                                1,
                                newestSnapshot.snapshotId,
                                Collections.singletonList(newestSnapshot));
                    }
                    assertTrue(latest.refresh());
                    assertFalse(latest.refresh());
                    assertEquals(newestRow, latest.get(oldKey));
                    assertEquals(widenedRow, retainedDirect.values());

                    latest.close();
                    assertEquals(widenedRow, retainedDirect.values());
                    assertEquals(
                            Collections.singletonList(oldRow.get(2)), oldProjection.get(oldKey));
                    oldProjection.close();
                    assertEquals(
                            Collections.singletonList(oldRow.get(2)), oldProjectionScan.nextRow());
                    assertNull(oldProjectionScan.nextRow());
                    assertEquals(oldRow, oldScan.nextRow());
                    assertNull(oldScan.nextRow());
                } finally {
                    if (retainedDirect != null) retainedDirect.close();
                    oldProjectionScan.close();
                    oldScan.close();
                    oldProjection.close();
                    fixed.close();
                    latest.close();
                }
                ByteArrayOutputStream serializedReaderPlan = new ByteArrayOutputStream();
                try (ObjectOutputStream output = new ObjectOutputStream(serializedReaderPlan)) {
                    output.writeObject(readerPlan);
                }
                try (ObjectInputStream input =
                                new ObjectInputStream(
                                        new ByteArrayInputStream(
                                                serializedReaderPlan.toByteArray()));
                        TableScanCursor worker =
                                ((TableScanPlan) input.readObject())
                                        .splits()
                                        .get(0)
                                        .openTypedScanner(config, 4096)) {
                    assertEquals(widenedRow, worker.nextRow());
                    assertNull(worker.nextRow());
                }
            }
        }

        try (CatalogTable descriptor = evolved) {
            assertEquals(1L, descriptor.catalogSchemaId());
            try (Db resumed = Db.resume(config, sourceDbId);
                    Table table = Table.open(resumed, physicalName)) {
                assertEquals(
                        newestRow,
                        table.get(
                                table.keyBuilder()
                                        .push(oldRow.get(0))
                                        .push(oldRow.get(1))
                                        .build()));
            }
            try (Db restored =
                            Db.resumeFromSnapshot(config, evolvedSnapshot.snapshotId, sourceDbId);
                    Table restoredTable = Table.open(restored, physicalName)) {
                assertEquals(
                        widenedRow,
                        restoredTable.get(
                                restoredTable
                                        .keyBuilder()
                                        .push(oldRow.get(0))
                                        .push(oldRow.get(1))
                                        .build()));
            }
            try (Db restored =
                            Db.openNewWithSnapshot(
                                    config,
                                    sourceDbId,
                                    evolvedSnapshot.snapshotId,
                                    null,
                                    null,
                                    io.cobble.ImportStorageMode.REFERENCE_PERSISTENT);
                    Table restoredTable = Table.open(restored, physicalName)) {
                assertEquals(
                        widenedRow,
                        restoredTable.get(
                                restoredTable
                                        .keyBuilder()
                                        .push(oldRow.get(0))
                                        .push(oldRow.get(1))
                                        .build()));
            }
            try (Db restored =
                            Db.openNewWithManifestPath(
                                    config,
                                    evolvedSnapshot.manifestPath,
                                    null,
                                    null,
                                    io.cobble.ImportStorageMode.REFERENCE_PERSISTENT);
                    Table restoredTable = Table.open(restored, physicalName)) {
                assertEquals(
                        widenedRow,
                        restoredTable.get(
                                restoredTable
                                        .keyBuilder()
                                        .push(oldRow.get(0))
                                        .push(oldRow.get(1))
                                        .build()));
            }
            CatalogTable.ReadOnlyTableBuilder missingSnapshot =
                    descriptor.readonlyTableBuilder(config);
            assertThrows(IllegalStateException.class, missingSnapshot::open);
            ReadOnlyTable snapshotTable =
                    descriptor
                            .readonlyTableBuilder(config)
                            .shardSnapshot(ownedDbId, ownedSnapshot.snapshotId)
                            .open();
            CatalogTable.ReadOnlyTableBuilder closedDescriptorBuilder =
                    descriptor
                            .readonlyTableBuilder(config)
                            .shardSnapshot(ownedDbId, ownedSnapshot.snapshotId);
            try {
                assertEquals(
                        LogicalTypes.int8(), snapshotTable.schema().fields().get(2).logicalType());
                assertEquals(
                        oldRow,
                        snapshotTable.get(
                                snapshotTable
                                        .keyBuilder()
                                        .push(oldRow.get(0))
                                        .push(oldRow.get(1))
                                        .build()));
                descriptor.close();
                assertThrows(IllegalStateException.class, closedDescriptorBuilder::open);
                assertEquals(
                        oldRow,
                        snapshotTable.get(
                                snapshotTable
                                        .keyBuilder()
                                        .push(oldRow.get(0))
                                        .push(oldRow.get(1))
                                        .build()));
                snapshotTable.close();
                snapshotTable.close();
                assertThrows(IllegalStateException.class, snapshotTable::schema);
            } finally {
                snapshotTable.close();
            }
        }
        try (Table portable = portablePlan.writerBuilder(config).bucket(0).open()) {
            assertEquals(LogicalTypes.int8(), portable.schema().fields().get(2).logicalType());
            portable.put(oldRow);
            portableSnapshot = portable.snapshot();
            assertTrue(portableSnapshot.dataSizeBytes > 0L);
        }
        try (Table resumed =
                portablePlan
                        .writerBuilder(config)
                        .bucket(0)
                        .resumeFromSnapshot(portableSnapshot.snapshotId)) {
            assertEquals(LogicalTypes.int8(), resumed.schema().fields().get(2).logicalType());
            assertEquals(
                    oldRow,
                    resumed.get(
                            resumed.keyBuilder().push(oldRow.get(0)).push(oldRow.get(1)).build()));
        }
        try (ReadOnlyDb readOnly = ReadOnlyDb.open(config, evolvedSnapshot.snapshotId, sourceDbId);
                ReadOnlyTable table = ReadOnlyTable.open(readOnly, physicalName)) {
            assertEquals(
                    widenedRow,
                    table.get(table.keyBuilder().push(oldRow.get(0)).push(oldRow.get(1)).build()));
        }
        try (TableReader tableReader = TableReader.open(config, physicalName, globalSnapshot.id)) {
            assertFalse(tableReader.refresh());
            assertEquals(
                    widenedRow,
                    tableReader.get(
                            tableReader
                                    .keyBuilder()
                                    .push(oldRow.get(0))
                                    .push(oldRow.get(1))
                                    .build()));
        }
        try (Reader reader = Reader.open(config, globalSnapshot.id);
                ScanOptions options = new ScanOptions().columnFamily(physicalName);
                ScanCursor cursor =
                        reader.scanWithOptions(0, new byte[0], new byte[] {(byte) 0xff}, options)) {
            ScanCursor.Entry entry = cursor.nextEntry();
            assertNotNull(entry);
            assertEquals(1, entry.columns.length);
            assertArrayEquals(
                    ValueCodec.encode(LogicalTypes.int64(), Value.int64(42L)), entry.columns[0]);
            assertNull(cursor.nextEntry());
        }
        try (Reader reader = Reader.open(config, globalSnapshot);
                ScanOptions options = new ScanOptions().columnFamily(physicalName);
                ScanCursor cursor = reader.scanWithOptions(0, null, null, options)) {
            ScanCursor.Entry entry = cursor.nextEntry();
            assertNotNull(entry);
            assertArrayEquals(
                    ValueCodec.encode(LogicalTypes.int64(), Value.int64(42L)), entry.columns[0]);
            assertNull(cursor.nextEntry());
        }
    }

    @Test
    void readonlyLoadTriggerIsExposedOnDb() throws IOException {
        Path dbDir = Files.createTempDirectory("cobble-java-readonly-load-db-");
        Config dbConfig = new Config().addVolume(dbDir.toString()).numColumns(1).totalBuckets(1);
        try (Db db = Db.open(dbConfig)) {
            assertEquals(0L, db.loadReadonlyFilesToPrimary());
        }
    }

    @Test
    void configSerializesSstReadMetadataCacheMode() {
        Config config = new Config();
        config.sstReadMetadataCacheMode = Config.SstReadMetadataCacheMode.LAZY;

        assertTrue(config.toJson().contains("\"sst_read_metadata_cache_mode\":\"lazy\""));
    }

    @Test
    void configSerializesPinnedMetadataLevel() {
        Config config = new Config();
        config.sstPinnedMetadataMaxLevel = 2;

        assertTrue(config.toJson().contains("\"sst_pinned_metadata_max_level\":2"));

        config.sstPinnedMetadataMaxLevel = -1;
        assertTrue(config.toJson().contains("\"sst_pinned_metadata_max_level\":-1"));

        config.sstPinnedMetadataPartitionsEnabled = true;
        assertTrue(config.toJson().contains("\"sst_pinned_metadata_partitions_enabled\":true"));
    }

    @Test
    void configSerializesVlogLowPriorityPrimaryPlacement() {
        Config config = new Config();
        config.vlogLowPriorityPrimaryEnabled = true;
        config.resumePrimaryResidualScanEnabled = false;

        assertTrue(config.toJson().contains("\"vlog_low_priority_primary_enabled\":true"));
        assertTrue(config.toJson().contains("\"resume_primary_residual_scan_enabled\":false"));
    }

    @Test
    void configSerializesWalOptions() {
        Config config = new Config();
        config.walEnabled = false;
        config.walFlushIntervalMs = 25L;

        assertTrue(config.toJson().contains("\"wal_enabled\":false"));
        assertTrue(config.toJson().contains("\"wal_flush_interval_ms\":25"));
    }

    @Test
    void configSerializesDedicatedCompactionOptions() {
        Config config = new Config();
        config.compactionMode = Config.CompactionMode.DEDICATED;
        config.runtimeManifestMode = Config.RuntimeManifestMode.AUTO;
        config.compactionDedicatedPollIntervalMs = 250L;
        config.compactionOrphanMinAgeMs = 30_000L;

        String json = config.toJson();
        assertTrue(json.contains("\"compaction_mode\":\"dedicated\""));
        assertTrue(json.contains("\"runtime_manifest_mode\":\"auto\""));
        assertTrue(json.contains("\"compaction_dedicated_poll_interval_ms\":250"));
        assertTrue(json.contains("\"compaction_orphan_min_age_ms\":30000"));
    }

    @Test
    void nativeMetricsAreExposedAsTypedImmutableSamples() throws IOException {
        Path dataDir = Files.createTempDirectory("cobble-java-metrics-");
        Config config = new Config().addVolume(dataDir.toString()).numColumns(1).totalBuckets(1);
        TableSchema schema =
                new TableSchema(
                        Collections.singletonList(new DataField(1, "id", LogicalTypes.int64())),
                        Collections.singletonList(1L),
                        Collections.singletonList(1L));

        try (Db db = Db.open(config);
                Table table = Table.create(db, "metrics", schema)) {
            List<MetricSample> metrics = db.metrics();
            assertFalse(metrics.isEmpty());
            MetricSample sample = metrics.get(0);
            assertNotNull(sample.name());
            assertNotNull(sample.type());
            assertNotNull(sample.value());
            assertThrows(
                    UnsupportedOperationException.class,
                    () -> sample.labels().put("unexpected", "value"));
            List<MetricSample> tableMetrics = table.metrics();
            assertFalse(tableMetrics.isEmpty());
            assertTrue(
                    tableMetrics.stream()
                            .allMatch(metric -> db.id().equals(metric.labels().get("db_id"))));
            assertThrows(UnsupportedOperationException.class, tableMetrics::clear);
            table.close();
            assertThrows(IllegalStateException.class, table::metrics);
        }
    }

    @Test
    void dbBulkReadWriteWithConfigJson() throws IOException {
        Path dataDir = Files.createTempDirectory("cobble-java-db-json-");
        Config config = new Config().addVolume(dataDir.toString()).numColumns(2).totalBuckets(1);

        try (Db db = Db.open(config)) {
            int count = 320;
            for (int i = 0; i < count; i++) {
                byte[] key = keyBytes("db-json", i);
                byte[] value = valueBytes("db-json-v", i);
                db.put(0, key, 0, value);
            }

            for (int i = 0; i < count; i++) {
                byte[] key = keyBytes("db-json", i);
                byte[] expected = valueBytes("db-json-v", i);
                assertArrayEquals(expected, db.get(0, key, 0));
            }

            try (ReadOptions options = ReadOptions.forColumn(0)) {
                for (int i = 0; i < count; i++) {
                    byte[] key = keyBytes("db-json", i);
                    byte[] expected = valueBytes("db-json-v", i);
                    assertArrayEquals(
                            expected, requiredSingleColumn(db.getWithOptions(0, key, options)));
                }
            }
            try (ReadOptions options = ReadOptions.forColumns(0, 1)) {
                for (int i = 0; i < count; i++) {
                    byte[] key = keyBytes("db-json", i);
                    byte[][] columns = db.getWithOptions(0, key, options);
                    assertNotNull(columns);
                    assertEquals(2, columns.length);
                    assertArrayEquals(valueBytes("db-json-v", i), columns[0]);
                    assertNull(columns[1]);
                }
            }
            for (int i = 0; i < count; i++) {
                byte[] key = keyBytes("db-json", i);
                byte[] expected = valueBytes("db-json-v", i);
                assertArrayEquals(expected, requiredSingleColumn(db.get(0, key)));
            }

            for (int i = 0; i < count; i += 3) {
                byte[] key = keyBytes("db-json", i);
                db.delete(0, key, 0);
            }

            for (int i = 0; i < count; i++) {
                byte[] key = keyBytes("db-json", i);
                byte[] value = db.get(0, key, 0);
                if (i % 3 == 0) {
                    assertNull(value);
                } else {
                    assertArrayEquals(valueBytes("db-json-v", i), value);
                }
            }
        }
    }

    @Test
    void singleDbBulkReadWriteWithConfigPath() throws IOException {
        Path dataDir = Files.createTempDirectory("cobble-java-single-path-");
        Path configPath =
                writeConfigFile(
                        dataDir,
                        new Config().addVolume(dataDir.toString()).numColumns(2).totalBuckets(1));

        try (SingleDb db = SingleDb.open(configPath.toString())) {
            int count = 280;
            for (int i = 0; i < count; i++) {
                byte[] key = keyBytes("single-path", i);
                byte[] value = valueBytes("single-path-v", i);
                db.put(0, key, 0, value);
            }

            for (int i = 0; i < count; i++) {
                byte[] key = keyBytes("single-path", i);
                assertArrayEquals(valueBytes("single-path-v", i), db.get(0, key, 0));
            }
            for (int i = 0; i < count; i++) {
                byte[] key = keyBytes("single-path", i);
                assertArrayEquals(
                        valueBytes("single-path-v", i), requiredSingleColumn(db.get(0, key)));
            }
            try (ReadOptions options = ReadOptions.forColumns(0, 1)) {
                for (int i = 0; i < count; i++) {
                    byte[] key = keyBytes("single-path", i);
                    byte[][] columns = db.getWithOptions(0, key, options);
                    assertNotNull(columns);
                    assertEquals(2, columns.length);
                    assertArrayEquals(valueBytes("single-path-v", i), columns[0]);
                    assertNull(columns[1]);
                }
            }

            for (int i = 1; i < count; i += 4) {
                db.delete(0, keyBytes("single-path", i), 0);
            }

            for (int i = 0; i < count; i++) {
                byte[] key = keyBytes("single-path", i);
                byte[] value = db.get(0, key, 0);
                if (i % 4 == 1) {
                    assertNull(value);
                } else {
                    assertArrayEquals(valueBytes("single-path-v", i), value);
                }
            }

            // Verify scan and scanWithOptions
            byte[] scanStart = new byte[] {0};
            byte[] scanEnd = new byte[] {(byte) 0xFF};
            int scannedRows = 0;
            try (ScanCursor cursor = db.scan(0, scanStart, scanEnd)) {
                for (ScanCursor.Entry ignored : cursor) {
                    scannedRows++;
                }
            }
            int expectedAlive = count - ((count - 1) / 4 + (1 < count ? 0 : -1));
            // count=280, deleted every i%4==1 from i=1: 70 deleted, 210 alive
            assertEquals(210, scannedRows);

            try (ScanOptions scanOptions = new ScanOptions().columns(0)) {
                try (ScanCursor cursor = db.scanWithOptions(0, scanStart, scanEnd, scanOptions)) {
                    int rows = 0;
                    for (ScanCursor.Entry entry : cursor) {
                        rows++;
                        assertEquals(1, entry.columns.length);
                    }
                    assertEquals(210, rows);
                }
            }

            try (ScanOptions scanOptions = new ScanOptions().columns(0).maxRows(3)) {
                try (ScanCursor cursor = db.scanWithOptions(0, scanStart, scanEnd, scanOptions)) {
                    int rows = 0;
                    for (ScanCursor.Entry ignored : cursor) {
                        rows++;
                    }
                    assertTrue(rows > 0 && rows <= 3);
                }
            }
        }
    }

    @Test
    void structuredDbBulkReadWriteWithConfigJson() throws IOException {
        Path dataDir = Files.createTempDirectory("cobble-java-structured-json-");
        Config config = new Config().addVolume(dataDir.toString()).numColumns(2).totalBuckets(1);

        try (io.cobble.structured.Db db = io.cobble.structured.Db.open(config)) {
            int count = 300;
            for (int i = 0; i < count; i++) {
                byte[] key = keyBytes("structured-json", i);
                byte[] value = valueBytes("structured-json-v", i);
                db.put(0, key, 0, value);
            }

            byte[] mergeKey = keyBytes("structured-json-merge", 1);
            db.put(0, mergeKey, 0, "base".getBytes(StandardCharsets.UTF_8));
            db.merge(0, mergeKey, 0, "-m1".getBytes(StandardCharsets.UTF_8));
            Row mergeRow = db.get(0, mergeKey);
            assertEquals("base-m1", new String(mergeRow.getBytes(0), StandardCharsets.UTF_8));
            try (io.cobble.structured.WriteOptions options =
                    io.cobble.structured.WriteOptions.withTtl(60)) {
                db.putWithOptions(
                        0,
                        mergeKey,
                        1,
                        ColumnValue.ofBytes("ttl-structured".getBytes(StandardCharsets.UTF_8)),
                        options);
                db.mergeWithOptions(
                        0,
                        mergeKey,
                        0,
                        ColumnValue.ofBytes("-m2".getBytes(StandardCharsets.UTF_8)),
                        options);
            }
            assertEquals(
                    "base-m1-m2",
                    new String(db.get(0, mergeKey).getBytes(0), StandardCharsets.UTF_8));
            assertArrayEquals(
                    "ttl-structured".getBytes(StandardCharsets.UTF_8),
                    db.get(0, mergeKey).getBytes(1));

            for (int i = 0; i < count; i++) {
                byte[] key = keyBytes("structured-json", i);
                assertArrayEquals(valueBytes("structured-json-v", i), db.get(0, key).getBytes(0));
            }

            for (int i = 2; i < count; i += 5) {
                db.delete(0, keyBytes("structured-json", i), 0);
            }

            for (int i = 0; i < count; i++) {
                byte[] key = keyBytes("structured-json", i);
                Row row = db.get(0, key);
                byte[] value = row != null ? row.getBytes(0) : null;
                if (i % 5 == 2) {
                    assertNull(value);
                } else {
                    assertArrayEquals(valueBytes("structured-json-v", i), value);
                }
            }
        }
    }

    @Test
    void rawWithOptionsNullFallsBackToKernelNoOptions() throws IOException {
        Path dataDir = Files.createTempDirectory("cobble-java-raw-null-options-");
        Config config = new Config().addVolume(dataDir.toString()).numColumns(2).totalBuckets(1);

        try (Db db = Db.open(config)) {
            byte[] key = "null-opt-key".getBytes(StandardCharsets.UTF_8);
            byte[] value = "null-opt-value".getBytes(StandardCharsets.UTF_8);

            db.putWithOptions(0, key, 0, value, null);
            assertArrayEquals(value, db.get(0, key, 0));

            byte[][] row = db.getWithOptions(0, key, (ReadOptions) null);
            assertNotNull(row);
            assertArrayEquals(value, row[0]);

            try (ScanCursor cursor =
                    db.scanWithOptions(0, key, "zz".getBytes(StandardCharsets.UTF_8), null)) {
                assertNotNull(cursor.nextEntry());
            }

            db.deleteWithOptions(0, key, 0, null);
            assertNull(db.get(0, key, 0));
        }
    }

    @Test
    void configJsonCanExplicitlyUseNoopGovernance() throws IOException {
        Path dataDir = Files.createTempDirectory("cobble-java-noop-governance-");
        Config config = new Config().addVolume(dataDir.toString()).numColumns(2).totalBuckets(1);
        config.governanceMode = Config.GovernanceMode.NOOP;

        try (Db ignored = Db.open(config)) {
            assertFalse(Files.exists(dataDir.resolve("MANIFEST")));
        }
    }

    @Test
    void structuredWithOptionsNullFallsBackToKernelNoOptions() throws IOException {
        Path dataDir = Files.createTempDirectory("cobble-java-structured-null-options-");
        Config config = new Config().addVolume(dataDir.toString()).numColumns(2).totalBuckets(1);

        try (io.cobble.structured.Db db = io.cobble.structured.Db.open(config)) {
            byte[] key = "st-null-opt-key".getBytes(StandardCharsets.UTF_8);
            byte[] value = "st-null-opt-value".getBytes(StandardCharsets.UTF_8);

            db.putWithOptions(0, key, 0, ColumnValue.ofBytes(value), null);
            Row row = db.getWithOptions(0, key, null);
            assertNotNull(row);
            assertArrayEquals(value, row.getBytes(0));

            try (io.cobble.structured.ScanCursor cursor =
                    db.scanWithOptions(0, key, "zz".getBytes(StandardCharsets.UTF_8), null)) {
                assertNotNull(cursor.nextRow());
            }

            db.deleteWithOptions(0, key, 0, null);
            Row deleted = db.get(0, key);
            assertTrue(deleted == null || deleted.getColumnValue(0) == null);
        }
    }

    @Test
    void structuredDbScanAndRawGet() throws IOException {
        Path dataDir = Files.createTempDirectory("cobble-java-structured-scan-");
        Config config = new Config().addVolume(dataDir.toString()).numColumns(2).totalBuckets(1);

        try (io.cobble.structured.Db db = io.cobble.structured.Db.open(config)) {
            int count = 500;
            for (int i = 0; i < count; i++) {
                byte[] key = scanKeyBytes("st-scan", i);
                db.put(0, key, 0, valueBytes("st-scan-v0", i));
            }

            // single-column get
            assertArrayEquals(
                    valueBytes("st-scan-v0", 42),
                    db.get(0, scanKeyBytes("st-scan", 42)).getBytes(0));

            // get with ReadOptions column projection
            try (io.cobble.structured.ReadOptions readOpts =
                    io.cobble.structured.ReadOptions.forColumns(0)) {
                Row projected = db.getWithOptions(0, scanKeyBytes("st-scan", 42), readOpts);
                assertNotNull(projected);
                assertArrayEquals(valueBytes("st-scan-v0", 42), projected.getBytes(0));
            }

            // scan with options
            try (io.cobble.structured.ScanOptions scanOpts =
                            new io.cobble.structured.ScanOptions().columns(0);
                    io.cobble.structured.ScanCursor cursor =
                            db.scanWithOptions(
                                    0,
                                    scanKeyBytes("st-scan", 100),
                                    scanKeyBytes("st-scan", 300),
                                    scanOpts)) {
                int rows = 0;
                for (Row ignored : cursor) {
                    rows++;
                }
                assertEquals(200, rows);
            }

            // default scan (no options)
            try (io.cobble.structured.ScanCursor cursor =
                    db.scan(0, scanKeyBytes("st-scan", 0), scanKeyBytes("st-scan", count))) {
                int rows = 0;
                for (Row ignored : cursor) {
                    rows++;
                }
                assertEquals(count, rows);
            }

            // id and time metadata
            assertNotNull(db.id());
            assertTrue(db.nowSeconds() >= 0);
        }
    }

    @Test
    void structuredDbSnapshotRestoreAndResume() throws IOException {
        Path dataDir = Files.createTempDirectory("cobble-java-structured-snap-");
        Config config = new Config().addVolume(dataDir.toString()).numColumns(2).totalBuckets(1);
        Path configPath = writeConfigFile(dataDir, config);
        String dbId;
        try (io.cobble.structured.Db db = io.cobble.structured.Db.open(config)) {
            dbId = db.id();
            int count = 180;
            for (int i = 0; i < count; i++) {
                db.put(0, keyBytes("st-snap", i), 0, valueBytes("st-snap-v", i));
            }

            PendingSnapshot<ShardSnapshot> pendingSnapshot = db.startAsyncSnapshot();
            ShardSnapshot shardSnapshot = awaitSnapshot(pendingSnapshot.future());
            assertNotNull(shardSnapshot);
            assertTrue(shardSnapshot.snapshotId >= 0);
            assertTrue(shardSnapshot.manifestPath.startsWith("file:"));
            assertTrue(db.retainSnapshot(shardSnapshot.snapshotId));

            // restore
            try (io.cobble.structured.Db restored =
                    io.cobble.structured.Db.resumeFromSnapshot(
                            configPath.toString(),
                            shardSnapshot.snapshotId,
                            dbId,
                            RecoveryMode.SNAPSHOT_ONLY)) {
                for (int i = 0; i < count; i++) {
                    assertArrayEquals(
                            valueBytes("st-snap-v", i),
                            restored.get(0, keyBytes("st-snap", i)).getBytes(0));
                }
            }

            try (io.cobble.structured.Db restoredNew =
                    io.cobble.structured.Db.openNewWithSnapshot(
                            configPath.toString(),
                            dbId,
                            shardSnapshot.snapshotId,
                            null,
                            null,
                            io.cobble.structured.ImportStorageMode.REFERENCE_PERSISTENT)) {
                assertNotEquals(dbId, restoredNew.id());
                for (int i = 0; i < count; i++) {
                    assertArrayEquals(
                            valueBytes("st-snap-v", i),
                            restoredNew.get(0, keyBytes("st-snap", i)).getBytes(0));
                }
            }

            // resume
            try (io.cobble.structured.Db resumed =
                    io.cobble.structured.Db.resume(
                            configPath.toString(), dbId, RecoveryMode.LATEST_WITH_WAL)) {
                for (int i = 0; i < count; i++) {
                    assertArrayEquals(
                            valueBytes("st-snap-v", i),
                            resumed.get(0, keyBytes("st-snap", i)).getBytes(0));
                }
            }
        }
    }

    @Test
    void structuredResumeFromSnapshotAndActiveSwitchFlow() throws IOException {
        Path dataDir = Files.createTempDirectory("cobble-java-structured-active-switch-");
        Config config = new Config().addVolume(dataDir.toString()).numColumns(1).totalBuckets(1);
        config.walEnabled = false;

        String dbId;
        long snapshot1;
        try (io.cobble.structured.Db db = io.cobble.structured.Db.open(config)) {
            dbId = db.id();
            db.put(
                    0,
                    "base".getBytes(StandardCharsets.UTF_8),
                    0,
                    "v1".getBytes(StandardCharsets.UTF_8));
            snapshot1 = db.snapshot().snapshotId;
            db.put(
                    0,
                    "newer".getBytes(StandardCharsets.UTF_8),
                    0,
                    "v2".getBytes(StandardCharsets.UTF_8));
            db.updateSchema().addListColumn(0, io.cobble.structured.ListConfig.defaults()).commit();
            assertTrue(
                    db.currentSchema().getColumnType(0)
                            instanceof io.cobble.structured.Schema.ColumnType.List);
            assertTrue(db.snapshot().snapshotId > snapshot1);

            db.switchToSnapshot(snapshot1);
            assertTrue(
                    db.currentSchema().getColumnType(0)
                            instanceof io.cobble.structured.Schema.ColumnType.Bytes);
            assertArrayEquals(
                    "v1".getBytes(StandardCharsets.UTF_8),
                    db.get(0, "base".getBytes(StandardCharsets.UTF_8)).getBytes(0));
            assertNull(db.get(0, "newer".getBytes(StandardCharsets.UTF_8)));
        }

        try (io.cobble.structured.Db historical =
                io.cobble.structured.Db.resumeFromSnapshot(config, snapshot1, dbId)) {
            assertArrayEquals(
                    "v1".getBytes(StandardCharsets.UTF_8),
                    historical.get(0, "base".getBytes(StandardCharsets.UTF_8)).getBytes(0));
            assertNull(historical.get(0, "newer".getBytes(StandardCharsets.UTF_8)));
        }
    }

    @Test
    void snapshotReadonlyReaderAndCoordinatorFlow() throws IOException {
        Path dataDir = Files.createTempDirectory("cobble-java-snapshot-");
        Config config = new Config().addVolume(dataDir.toString()).numColumns(2).totalBuckets(1);
        Path configPath = writeConfigFile(dataDir, config);
        try (Db db = Db.open(config)) {
            String dbId = db.id();
            int count = 220;
            for (int i = 0; i < count; i++) {
                db.put(0, keyBytes("snapshot", i), 0, valueBytes("snapshot-v", i));
            }
            CompletableFuture<ShardSnapshot> shardSnapshotFuture = db.asyncSnapshot();
            ShardSnapshot shardSnapshot = awaitSnapshot(shardSnapshotFuture);
            assertNotNull(shardSnapshot);
            assertTrue(shardSnapshot.snapshotId >= 0);
            assertNotNull(shardSnapshot.manifestPath);
            assertFalse(shardSnapshot.manifestPath.isEmpty());
            assertNotNull(shardSnapshot.ranges);
            assertFalse(shardSnapshot.ranges.isEmpty());
            assertNotNull(shardSnapshot.columnFamilies);
            assertEquals(0, shardSnapshot.columnFamilies.get("default").id);
            assertTrue(shardSnapshot.dataSizeBytes > 0L);
            assertTrue(shardSnapshot.incrementalDataSizeBytes > 0L);
            assertTrue(db.retainSnapshot(shardSnapshot.snapshotId));

            try (ReadOnlyDb readOnlyDb =
                    ReadOnlyDb.open(configPath.toString(), shardSnapshot.snapshotId, dbId)) {
                for (int i = 0; i < 220; i++) {
                    assertArrayEquals(
                            valueBytes("snapshot-v", i),
                            readOnlyDb.get(0, keyBytes("snapshot", i), 0));
                }
            }

            try (DbCoordinator coordinator = DbCoordinator.open(configPath.toString())) {
                GlobalSnapshot materialized =
                        coordinator.materializeGlobalSnapshot(
                                1,
                                shardSnapshot.snapshotId,
                                Collections.singletonList(shardSnapshot));
                assertNotNull(materialized);
                assertEquals(shardSnapshot.snapshotId, materialized.id);
                GlobalSnapshot globalSnapshot =
                        coordinator.getGlobalSnapshot(shardSnapshot.snapshotId);
                assertNotNull(globalSnapshot);
                assertEquals(shardSnapshot.snapshotId, globalSnapshot.id);
                assertNotNull(globalSnapshot.shardSnapshots);
                assertEquals(1, globalSnapshot.shardSnapshots.size());
                assertNotNull(globalSnapshot.columnFamilyIds);
                assertEquals(Integer.valueOf(0), globalSnapshot.columnFamilyIds.get("default"));
                assertFalse(coordinator.listGlobalSnapshots().isEmpty());
            }

            try (Reader reader = Reader.openCurrent(configPath.toString())) {
                assertEquals("current", reader.readMode());
                assertEquals(-1L, reader.configuredSnapshotId());
                for (int i = 0; i < 220; i++) {
                    assertArrayEquals(
                            valueBytes("snapshot-v", i), reader.get(0, keyBytes("snapshot", i), 0));
                }
                reader.refresh();
                assertFalse(reader.listGlobalSnapshots().isEmpty());
            }
        }
    }

    @Test
    void asyncSnapshotCanBeCancelledBeforePublication() throws IOException {
        Path dataDir = Files.createTempDirectory("cobble-java-cancel-snapshot-");
        Config config = new Config().addVolume(dataDir.toString()).numColumns(2).totalBuckets(1);

        try (Db db = Db.open(config)) {
            for (int i = 0; i < 2048; i++) {
                db.put(0, keyBytes("cancel-snapshot", i), 0, valueBytes("cancel-snapshot-v", i));
            }

            PendingSnapshot<ShardSnapshot> pendingSnapshot = db.startAsyncSnapshot();
            assertTrue(db.cancelSnapshot(pendingSnapshot.snapshotId()));

            ExecutionException exception =
                    assertThrows(ExecutionException.class, () -> pendingSnapshot.future().get());
            assertInstanceOf(CancelledError.class, exception.getCause());
        }
    }

    @Test
    void detachedSnapshotMetadataLoader() throws Exception {
        Path dataDir = Files.createTempDirectory("cobble-java-detached-snapshot-");
        Config config = new Config().addVolume(dataDir.toString()).numColumns(2).totalBuckets(1);
        String dbId;
        String manifestPath;
        ShardSnapshot completed;

        try (Db db = Db.open(config)) {
            dbId = db.id();
            for (int i = 0; i < 64; i++) {
                db.put(0, keyBytes("detached-snapshot", i), 0, valueBytes("detached-value", i));
            }

            PendingSnapshot<ShardSnapshot> pending = db.startAsyncSnapshot();
            completed = awaitSnapshot(pending.future());
            manifestPath = completed.manifestPath;
            assertTrue(manifestPath.startsWith("file:"));
            assertTrue(manifestPath.contains("SNAPSHOT-" + pending.snapshotId()));
        }

        ShardSnapshot loaded = SnapshotTools.loadShardSnapshot(config, dbId, manifestPath);
        assertEquals(completed.snapshotId, loaded.snapshotId);
        assertEquals(completed.dbId, loaded.dbId);
        assertEquals(completed.manifestPath, loaded.manifestPath);
        assertEquals(completed.schemaId, loaded.schemaId);
        assertEquals(completed.ranges.size(), loaded.ranges.size());
        assertEquals(completed.columnFamilies.keySet(), loaded.columnFamilies.keySet());

        assertThrows(
                IllegalArgumentException.class,
                () -> SnapshotTools.loadShardSnapshot(config, "", manifestPath));
        IllegalArgumentException relativePath =
                assertThrows(
                        IllegalArgumentException.class,
                        () -> SnapshotTools.loadShardSnapshot(config, dbId, "snapshot/SNAPSHOT-0"));
        assertTrue(relativePath.getMessage().contains("manifestPath must be absolute"));

        try (io.cobble.structured.Db db = io.cobble.structured.Db.open(config)) {
            PendingSnapshot<ShardSnapshot> pending = db.startAsyncSnapshot();
            ShardSnapshot snapshot = awaitSnapshot(pending.future());
            assertEquals(
                    snapshot.schemaId,
                    SnapshotTools.loadShardSnapshot(config, db.id(), snapshot.manifestPath)
                            .schemaId);
        }
    }

    @Test
    void coordinatorRetentionAndRetainExpireFlow() throws IOException {
        Path dataDir = Files.createTempDirectory("cobble-java-coordinator-retention-");
        Config config = new Config().addVolume(dataDir.toString()).numColumns(2).totalBuckets(1);
        config.snapshotRetention = 1;
        Path configPath = writeConfigFile(dataDir, config);

        try (Db db = Db.open(configPath.toString());
                DbCoordinator coordinator = DbCoordinator.open(configPath.toString())) {
            db.put(0, keyBytes("coord-ret", 1), 0, valueBytes("coord-ret-v", 1));
            ShardSnapshot s1 = db.snapshot();
            GlobalSnapshot g1 =
                    coordinator.materializeGlobalSnapshot(
                            1, s1.snapshotId, Collections.singletonList(s1));
            assertTrue(coordinator.retainSnapshot(g1.id));

            db.put(0, keyBytes("coord-ret", 2), 0, valueBytes("coord-ret-v", 2));
            ShardSnapshot s2 = db.snapshot();
            GlobalSnapshot g2 =
                    coordinator.materializeGlobalSnapshot(
                            1, s2.snapshotId, Collections.singletonList(s2));

            List<GlobalSnapshot> listed = coordinator.listGlobalSnapshots();
            assertEquals(2, listed.size());
            assertTrue(listed.stream().anyMatch(s -> s.id == g1.id));
            assertTrue(listed.stream().anyMatch(s -> s.id == g2.id));

            assertTrue(coordinator.expireSnapshot(g1.id));
            listed = coordinator.listGlobalSnapshots();
            assertEquals(1, listed.size());
            assertEquals(g2.id, listed.get(0).id);
        }
    }

    @Test
    void singleDbSnapshotRetainExpireAndListSnapshots() throws IOException {
        Path dataDir = Files.createTempDirectory("cobble-java-single-snapshot-lifecycle-");
        Config config = new Config().addVolume(dataDir.toString()).numColumns(2).totalBuckets(1);
        config.snapshotRetention = 1;

        try (SingleDb db = SingleDb.open(config)) {
            db.put(0, keyBytes("single-snap", 1), 0, valueBytes("single-snap-v", 1));
            GlobalSnapshot global1 = db.snapshot();
            assertTrue(db.retainSnapshot(global1.id));

            db.put(0, keyBytes("single-snap", 2), 0, valueBytes("single-snap-v", 2));
            GlobalSnapshot global2 = db.snapshot();

            List<GlobalSnapshot> listed = db.listSnapshots();
            assertEquals(2, listed.size());
            assertTrue(listed.stream().anyMatch(s -> s.id == global1.id));
            assertTrue(listed.stream().anyMatch(s -> s.id == global2.id));

            assertTrue(db.expireSnapshot(global1.id));
            listed = db.listSnapshots();
            assertEquals(1, listed.size());
            assertEquals(global2.id, listed.get(0).id);
        }
    }

    @Test
    void singleDbResumeFromGlobalSnapshot() throws IOException {
        Path dataDir = Files.createTempDirectory("cobble-java-single-resume-");
        Config config = new Config().addVolume(dataDir.toString()).numColumns(2).totalBuckets(1);
        Path configPath = writeConfigFile(dataDir, config);

        long globalSnapshotId;
        try (SingleDb db = SingleDb.open(configPath.toString())) {
            for (int i = 0; i < 120; i++) {
                db.put(0, keyBytes("single-resume", i), 0, valueBytes("single-resume-v", i));
            }
            GlobalSnapshot globalSnapshot = db.snapshot();
            assertNotNull(globalSnapshot);
            globalSnapshotId = globalSnapshot.id;
            assertTrue(db.retainSnapshot(globalSnapshotId));
        }

        try (SingleDb resumed =
                SingleDb.resume(
                        configPath.toString(), globalSnapshotId, RecoveryMode.SNAPSHOT_ONLY)) {
            for (int i = 0; i < 120; i++) {
                assertArrayEquals(
                        valueBytes("single-resume-v", i),
                        resumed.get(0, keyBytes("single-resume", i), 0));
            }
            resumed.put(
                    0, keyBytes("single-resume-new", 1), 0, valueBytes("single-resume-new-v", 1));
            assertArrayEquals(
                    valueBytes("single-resume-new-v", 1),
                    resumed.get(0, keyBytes("single-resume-new", 1), 0));
        }
    }

    @Test
    void snapshotRestoreAndResumeFlow() throws IOException {
        Path dataDir = Files.createTempDirectory("cobble-java-restore-");
        Config config = new Config().addVolume(dataDir.toString()).numColumns(2).totalBuckets(1);
        Path configPath = writeConfigFile(dataDir, config);
        String dbId;
        try (Db db = Db.open(config)) {
            dbId = db.id();
            int count = 180;
            for (int i = 0; i < count; i++) {
                db.put(0, keyBytes("restore", i), 0, valueBytes("restore-v", i));
            }
            ShardSnapshot shardSnapshot = db.snapshot();
            assertTrue(db.retainSnapshot(shardSnapshot.snapshotId));
            assertNotNull(shardSnapshot.manifestPath);
            assertFalse(shardSnapshot.manifestPath.isEmpty());
            assertTrue(shardSnapshot.dataSizeBytes > 0L);
            assertTrue(shardSnapshot.incrementalDataSizeBytes > 0L);
            try (Db restored =
                    Db.resumeFromSnapshot(
                            configPath.toString(),
                            shardSnapshot.snapshotId,
                            dbId,
                            RecoveryMode.SNAPSHOT_ONLY)) {
                for (int i = 0; i < 180; i++) {
                    assertArrayEquals(
                            valueBytes("restore-v", i), restored.get(0, keyBytes("restore", i), 0));
                }
            }
            try (Db restoredNew =
                    Db.openNewWithSnapshot(
                            configPath.toString(),
                            dbId,
                            shardSnapshot.snapshotId,
                            null,
                            null,
                            io.cobble.ImportStorageMode.REFERENCE_PERSISTENT)) {
                assertNotEquals(dbId, restoredNew.id());
                for (int i = 0; i < 180; i++) {
                    assertArrayEquals(
                            valueBytes("restore-v", i),
                            restoredNew.get(0, keyBytes("restore", i), 0));
                }
            }
            try (Db restoredFromManifest =
                    Db.openNewWithManifestPath(
                            configPath.toString(),
                            shardSnapshot.manifestPath,
                            null,
                            null,
                            io.cobble.ImportStorageMode.REFERENCE_PERSISTENT)) {
                assertNotEquals(dbId, restoredFromManifest.id());
                for (int i = 0; i < 180; i++) {
                    assertArrayEquals(
                            valueBytes("restore-v", i),
                            restoredFromManifest.get(0, keyBytes("restore", i), 0));
                }
            }
            try (Db resumed =
                    Db.resume(configPath.toString(), dbId, RecoveryMode.LATEST_WITH_WAL)) {
                for (int i = 0; i < 180; i++) {
                    assertArrayEquals(
                            valueBytes("restore-v", i), resumed.get(0, keyBytes("restore", i), 0));
                }
            }
        }
    }

    @Test
    void resumeFromSnapshotAndActiveSwitchFlow() throws IOException {
        Path dataDir = Files.createTempDirectory("cobble-java-active-switch-");
        Config config = new Config().addVolume(dataDir.toString()).numColumns(1).totalBuckets(1);
        config.walEnabled = false;
        Path configPath = writeConfigFile(dataDir, config);

        String dbId;
        long snapshot1;
        try (Db db = Db.open(config)) {
            dbId = db.id();
            db.put(
                    0,
                    "base".getBytes(StandardCharsets.UTF_8),
                    0,
                    "v1".getBytes(StandardCharsets.UTF_8));
            snapshot1 = db.snapshot().snapshotId;

            db.put(
                    0,
                    "newer".getBytes(StandardCharsets.UTF_8),
                    0,
                    "v2".getBytes(StandardCharsets.UTF_8));
            long snapshot2 = db.snapshot().snapshotId;
            assertTrue(snapshot2 > snapshot1);

            db.switchToSnapshot(snapshot1);
            assertArrayEquals(
                    "v1".getBytes(StandardCharsets.UTF_8),
                    db.get(0, "base".getBytes(StandardCharsets.UTF_8), 0));
            assertNull(db.get(0, "newer".getBytes(StandardCharsets.UTF_8), 0));
        }

        try (Db historical = Db.resumeFromSnapshot(config, snapshot1, dbId)) {
            assertArrayEquals(
                    "v1".getBytes(StandardCharsets.UTF_8),
                    historical.get(0, "base".getBytes(StandardCharsets.UTF_8), 0));
            assertNull(historical.get(0, "newer".getBytes(StandardCharsets.UTF_8), 0));
        }

        try (Db historical =
                Db.resumeFromSnapshot(
                        configPath.toString(), snapshot1, dbId, RecoveryMode.SNAPSHOT_ONLY)) {
            assertNull(historical.get(0, "newer".getBytes(StandardCharsets.UTF_8), 0));
        }

        try (Db latest = Db.resume(config, dbId, RecoveryMode.SNAPSHOT_ONLY)) {
            assertArrayEquals(
                    "v2".getBytes(StandardCharsets.UTF_8),
                    latest.get(0, "newer".getBytes(StandardCharsets.UTF_8), 0));
        }
    }

    @Test
    void rangeOpenExpandAndShrinkFlow() throws IOException {
        Path dataDir = Files.createTempDirectory("cobble-java-rescale-");
        Config config = new Config().addVolume(dataDir.toString()).numColumns(1).totalBuckets(4);

        try (Db source = Db.open(config, 2, 3)) {
            source.put(2, keyBytes("rescale-source", 2), 0, valueBytes("rescale-source-v", 2));
            ShardSnapshot shardSnapshot = source.snapshot();
            assertEquals(1, shardSnapshot.ranges.size());
            assertEquals(2, shardSnapshot.ranges.get(0).start);
            assertEquals(3, shardSnapshot.ranges.get(0).end);
            assertTrue(source.retainSnapshot(shardSnapshot.snapshotId));

            try (Db target = Db.open(config, 0, 1)) {
                target.put(0, keyBytes("rescale-target", 0), 0, valueBytes("rescale-target-v", 0));

                assertTrue(
                        target.expandBucket(
                                        source.id(),
                                        shardSnapshot.snapshotId,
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
                                            shardSnapshot.snapshotId,
                                            new int[] {2},
                                            new int[] {2},
                                            mode);
                            Db manifest =
                                    Db.openNewWithManifestPath(
                                            config,
                                            shardSnapshot.manifestPath,
                                            new int[] {2},
                                            new int[] {2},
                                            mode)) {
                        assertNotEquals(source.id(), fresh.id());
                        assertNotEquals(source.id(), manifest.id());
                        fresh.waitForImportAdoption(10_000L);
                        manifest.waitForImportAdoption(10_000L);
                        assertNotNull(fresh.get(2, keyBytes("rescale-source", 2), 0));
                        assertNotNull(manifest.get(2, keyBytes("rescale-source", 2), 0));
                    }
                }

                assertArrayEquals(
                        valueBytes("rescale-source-v", 2),
                        target.get(2, keyBytes("rescale-source", 2), 0));

                assertTrue(target.shrinkBucket(new int[] {2}, new int[] {3}) >= 0L);
                assertArrayEquals(
                        valueBytes("rescale-target-v", 0),
                        target.get(0, keyBytes("rescale-target", 0), 0));
                assertNull(target.get(2, keyBytes("rescale-source", 2), 0));

                assertThrows(
                        IllegalArgumentException.class,
                        () ->
                                target.expandBucket(
                                        source.id(),
                                        shardSnapshot.snapshotId,
                                        new int[] {2},
                                        new int[] {3},
                                        null,
                                        new RescaleOptions()));
                assertThrows(
                        IllegalArgumentException.class,
                        () ->
                                target.expandBucket(
                                        source.id(),
                                        shardSnapshot.snapshotId,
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
                                                shardSnapshot.manifestPath,
                                                new int[] {2},
                                                new int[] {3},
                                                ImportStorageMode.REFERENCE_PERSISTENT,
                                                options)
                                        : target.expandBucket(
                                                source.id(),
                                                shardSnapshot.snapshotId,
                                                new int[] {2},
                                                new int[] {3},
                                                ImportStorageMode.REFERENCE_PERSISTENT,
                                                options);
                        assertEquals(shardSnapshot.snapshotId, imported);
                        assertArrayEquals(
                                valueBytes("rescale-source-v", 2),
                                target.get(2, keyBytes("rescale-source", 2), 0));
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
                                valueBytes("rescale-target-v", 0),
                                target.get(0, keyBytes("rescale-target", 0), 0));
                        assertNull(target.get(2, keyBytes("rescale-source", 2), 0));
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
    void dbScanWithBatchCursor() throws IOException {
        Path dataDir = Files.createTempDirectory("cobble-java-db-scan-");
        Config config = new Config().addVolume(dataDir.toString()).numColumns(2).totalBuckets(1);
        try (Db db = Db.open(config)) {
            int count = 1200;
            for (int i = 0; i < count; i++) {
                byte[] key = scanKeyBytes("scan-db", i);
                db.put(0, key, 0, valueBytes("scan-db-v0", i));
                db.put(0, key, 1, valueBytes("scan-db-v1", i));
            }
            try (ScanOptions options = new ScanOptions().readAheadBytes(256 * 1024).columns(0, 1);
                    ScanCursor cursor =
                            db.scanWithOptions(
                                    0,
                                    scanKeyBytes("scan-db", 100),
                                    scanKeyBytes("scan-db", 900),
                                    options)) {
                List<String> keys = new ArrayList<String>();
                List<String> value0 = new ArrayList<String>();
                List<String> value1 = new ArrayList<String>();
                for (ScanCursor.Entry entry : cursor) {
                    keys.add(new String(entry.key, StandardCharsets.UTF_8));
                    assertEquals(2, entry.columns.length);
                    value0.add(new String(entry.columns[0], StandardCharsets.UTF_8));
                    value1.add(new String(entry.columns[1], StandardCharsets.UTF_8));
                }
                assertFalse(keys.isEmpty());
                for (int i = 0; i < keys.size(); i++) {
                    String key = keys.get(i);
                    int index = Integer.parseInt(key.substring(key.lastIndexOf('-') + 1));
                    assertTrue(index >= 100 && index < 900);
                    assertEquals("scan-db-v0-value-" + index + "-payload", value0.get(i));
                    assertEquals("scan-db-v1-value-" + index + "-payload", value1.get(i));
                }
            }
            try (ScanCursor cursor =
                    db.scan(0, scanKeyBytes("scan-db", 100), scanKeyBytes("scan-db", 900))) {
                int rows = 0;
                for (ScanCursor.Entry entry : cursor) {
                    rows++;
                    assertEquals(2, entry.columns.length);
                }
                assertTrue(rows > 0);
            }
        }
    }

    @Test
    void dbScanReusesNativeScanOptionsHandle() throws IOException {
        Path dataDir = Files.createTempDirectory("cobble-java-db-scan-reuse-");
        Config config = new Config().addVolume(dataDir.toString()).numColumns(2).totalBuckets(1);
        try (Db db = Db.open(config)) {
            int count = 220;
            for (int i = 0; i < count; i++) {
                byte[] key = scanKeyBytes("scan-reuse", i);
                db.put(0, key, 0, valueBytes("scan-reuse-v0", i));
                db.put(0, key, 1, valueBytes("scan-reuse-v1", i));
            }
            try (ScanOptions options = new ScanOptions().columns(0, 1)) {
                int firstRows = 0;
                try (ScanCursor first =
                        db.scanWithOptions(
                                0,
                                scanKeyBytes("scan-reuse", 0),
                                scanKeyBytes("scan-reuse", 220),
                                options)) {
                    for (ScanCursor.Entry entry : first) {
                        assertEquals(2, entry.columns.length);
                        firstRows++;
                    }
                }
                assertTrue(firstRows > 0);

                options.readAheadBytes(64 * 1024);
                int secondRows = 0;
                try (ScanCursor second =
                        db.scanWithOptions(
                                0,
                                scanKeyBytes("scan-reuse", 0),
                                scanKeyBytes("scan-reuse", 220),
                                options)) {
                    for (ScanCursor.Entry entry : second) {
                        assertEquals(2, entry.columns.length);
                        secondRows++;
                    }
                }
                assertEquals(firstRows, secondRows);
            }
        }
    }

    @Test
    void dbScanLargeDatasetWithProjectedColumnsOverWideSchema() throws IOException {
        Path dataDir = Files.createTempDirectory("cobble-java-db-scan-large-");
        Config config = new Config().addVolume(dataDir.toString()).numColumns(4).totalBuckets(1);
        final int rowCount = 18_000;
        final int selectedColumnPayloadBytes = 4 * 1024;
        final long minimumScannedBytes = 128L * 1024L * 1024L;

        try (Db db = Db.open(config)) {
            for (int i = 0; i < rowCount; i++) {
                byte[] key = scanKeyBytes("scan-large", i);
                db.put(0, key, 0, largeValueBytes("scan-large-c0", i, selectedColumnPayloadBytes));
                db.put(0, key, 1, valueBytes("scan-large-c1", i));
                db.put(0, key, 2, largeValueBytes("scan-large-c2", i, selectedColumnPayloadBytes));
            }

            long scannedBytes = 0L;
            int scannedRows = 0;
            try (ScanOptions options = new ScanOptions().columns(0, 2);
                    ScanCursor cursor =
                            db.scanWithOptions(
                                    0,
                                    scanKeyBytes("scan-large", 0),
                                    scanKeyBytes("scan-large", rowCount + 1),
                                    options)) {
                for (ScanCursor.Entry entry : cursor) {
                    assertEquals(
                            2, entry.columns.length, "only selected columns should be returned");
                    scannedBytes += entry.columns[0].length;
                    scannedBytes += entry.columns[1].length;
                    scannedRows++;
                }
            }

            assertTrue(scannedRows > 0);
            assertTrue(
                    scannedBytes >= minimumScannedBytes,
                    "expected scanned bytes >= 128MB, actual=" + scannedBytes);
        }
    }

    @Test
    void dbMergeAndWriteOptionsWithTtl() throws IOException {
        Path dataDir = Files.createTempDirectory("cobble-java-db-merge-ttl-");
        Config config = new Config().addVolume(dataDir.toString()).numColumns(2).totalBuckets(1);
        config.ttlEnabled = true;
        config.defaultTtlSeconds = null;
        config.timeProvider = Config.TimeProviderKind.MANUAL;

        try (Db db = Db.open(config)) {
            byte[] key = keyBytes("db-merge-ttl", 1);
            db.put(0, key, 0, "a".getBytes(StandardCharsets.UTF_8));
            db.merge(0, key, 0, "b".getBytes(StandardCharsets.UTF_8));
            db.merge(0, key, 0, "c".getBytes(StandardCharsets.UTF_8));
            assertEquals("abc", new String(db.get(0, key, 0), StandardCharsets.UTF_8));

            try (WriteOptions options = WriteOptions.withTtl(10)) {
                db.putWithOptions(0, key, 1, "ttl-put".getBytes(StandardCharsets.UTF_8), options);
            }

            assertArrayEquals("ttl-put".getBytes(StandardCharsets.UTF_8), db.get(0, key, 1));
            db.setTime(11);
            assertNull(db.get(0, key, 1), "ttl put should expire after manual time advances");

            byte[] mergeTtlKey = keyBytes("db-merge-ttl", 2);
            db.put(0, mergeTtlKey, 0, "x".getBytes(StandardCharsets.UTF_8));
            try (WriteOptions options = new WriteOptions().ttlSeconds(10)) {
                db.mergeWithOptions(
                        0, mergeTtlKey, 0, "y".getBytes(StandardCharsets.UTF_8), options);
            }
            assertEquals("xy", new String(db.get(0, mergeTtlKey, 0), StandardCharsets.UTF_8));
            db.setTime(22);
            assertEquals(
                    "x",
                    new String(db.get(0, mergeTtlKey, 0), StandardCharsets.UTF_8),
                    "expired merge operand should fall back to base put value");

            byte[] mergeOnlyTtlKey = keyBytes("db-merge-ttl", 3);
            try (WriteOptions options = new WriteOptions().ttlSeconds(5)) {
                db.mergeWithOptions(
                        0, mergeOnlyTtlKey, 0, "z".getBytes(StandardCharsets.UTF_8), options);
            }
            assertNotNull(db.get(0, mergeOnlyTtlKey, 0));
            db.setTime(28);
            assertNull(
                    db.get(0, mergeOnlyTtlKey, 0),
                    "ttl merge should expire merge-only value after manual time advances");
        }
    }

    @Test
    void singleDbMergeAndWriteOptionsWithTtl() throws IOException {
        Path dataDir = Files.createTempDirectory("cobble-java-single-merge-ttl-");
        Config config = new Config().addVolume(dataDir.toString()).numColumns(2).totalBuckets(1);
        config.ttlEnabled = true;
        config.defaultTtlSeconds = null;
        config.timeProvider = Config.TimeProviderKind.MANUAL;

        try (SingleDb db = SingleDb.open(config)) {
            byte[] key = keyBytes("single-merge-ttl", 1);
            db.put(0, key, 0, "m".getBytes(StandardCharsets.UTF_8));
            db.merge(0, key, 0, "n".getBytes(StandardCharsets.UTF_8));
            assertEquals("mn", new String(db.get(0, key, 0), StandardCharsets.UTF_8));

            try (WriteOptions options = WriteOptions.withTtl(5)) {
                db.putWithOptions(0, key, 1, "ttl".getBytes(StandardCharsets.UTF_8), options);
            }
            assertArrayEquals("ttl".getBytes(StandardCharsets.UTF_8), db.get(0, key, 1));
            db.setTime(6);
            assertNull(db.get(0, key, 1));

            byte[] mergeTtlKey = keyBytes("single-merge-ttl", 2);
            db.put(0, mergeTtlKey, 0, "p".getBytes(StandardCharsets.UTF_8));
            try (WriteOptions options = new WriteOptions().ttlSeconds(5)) {
                db.mergeWithOptions(
                        0, mergeTtlKey, 0, "q".getBytes(StandardCharsets.UTF_8), options);
            }
            assertEquals("pq", new String(db.get(0, mergeTtlKey, 0), StandardCharsets.UTF_8));
            db.setTime(12);
            assertEquals("p", new String(db.get(0, mergeTtlKey, 0), StandardCharsets.UTF_8));

            byte[] mergeOnlyTtlKey = keyBytes("single-merge-ttl", 3);
            try (WriteOptions options = new WriteOptions().ttlSeconds(3)) {
                db.mergeWithOptions(
                        0, mergeOnlyTtlKey, 0, "r".getBytes(StandardCharsets.UTF_8), options);
            }
            assertNotNull(db.get(0, mergeOnlyTtlKey, 0));
            db.setTime(16);
            assertNull(db.get(0, mergeOnlyTtlKey, 0));
        }
    }

    @Test
    void readOnlyAndReaderScanWithBatchCursor() throws IOException {
        Path dataDir = Files.createTempDirectory("cobble-java-ro-reader-scan-");
        Config config = new Config().addVolume(dataDir.toString()).numColumns(2).totalBuckets(1);
        Path configPath = writeConfigFile(dataDir, config);
        try (Db db = Db.open(config)) {
            String dbId = db.id();
            int count = 950;
            for (int i = 0; i < count; i++) {
                byte[] key = scanKeyBytes("scan-ro", i);
                db.put(0, key, 0, valueBytes("scan-ro-v0", i));
                db.put(0, key, 1, valueBytes("scan-ro-v1", i));
            }
            ShardSnapshot shardSnapshot = db.snapshot();
            assertTrue(db.retainSnapshot(shardSnapshot.snapshotId));
            try (ReadOnlyDb readOnlyDb =
                    ReadOnlyDb.open(configPath.toString(), shardSnapshot.snapshotId, dbId)) {
                assertArrayEquals(
                        valueBytes("scan-ro-v0", 10),
                        requiredSingleColumn(readOnlyDb.get(0, scanKeyBytes("scan-ro", 10))));
                try (ReadOptions readOptions = ReadOptions.forColumn(0)) {
                    assertArrayEquals(
                            valueBytes("scan-ro-v0", 10),
                            requiredSingleColumn(
                                    readOnlyDb.getWithOptions(
                                            0, scanKeyBytes("scan-ro", 10), readOptions)));
                }
                try (ReadOptions readOptions = ReadOptions.forColumns(0, 1)) {
                    byte[][] columns =
                            readOnlyDb.getWithOptions(0, scanKeyBytes("scan-ro", 10), readOptions);
                    assertNotNull(columns);
                    assertEquals(2, columns.length);
                    assertArrayEquals(valueBytes("scan-ro-v0", 10), columns[0]);
                    assertArrayEquals(valueBytes("scan-ro-v1", 10), columns[1]);
                }
                try (ScanOptions options = new ScanOptions().columns(0, 1);
                        ScanCursor cursor =
                                readOnlyDb.scanWithOptions(
                                        0,
                                        scanKeyBytes("scan-ro", 10),
                                        scanKeyBytes("scan-ro", 510),
                                        options)) {
                    int rows = 0;
                    String first = null;
                    String last = null;
                    for (ScanCursor.Entry entry : cursor) {
                        String key = new String(entry.key, StandardCharsets.UTF_8);
                        assertEquals(2, entry.columns.length);
                        String value0 = new String(entry.columns[0], StandardCharsets.UTF_8);
                        String value1 = new String(entry.columns[1], StandardCharsets.UTF_8);
                        if (first == null) {
                            first = key + "|" + value0 + "|" + value1;
                        }
                        last = key + "|" + value0 + "|" + value1;
                        rows++;
                    }
                    assertEquals(500, rows);
                    assertEquals(
                            scanKeyString("scan-ro", 10)
                                    + "|scan-ro-v0-value-10-payload|scan-ro-v1-value-10-payload",
                            first);
                    assertEquals(
                            scanKeyString("scan-ro", 509)
                                    + "|scan-ro-v0-value-509-payload|scan-ro-v1-value-509-payload",
                            last);
                }
            }
            try (DbCoordinator coordinator = DbCoordinator.open(configPath.toString())) {
                coordinator.materializeGlobalSnapshot(
                        1, shardSnapshot.snapshotId, Collections.singletonList(shardSnapshot));
            }
            try (Reader reader = Reader.openCurrent(configPath.toString())) {
                assertArrayEquals(
                        valueBytes("scan-ro-v0", 400),
                        requiredSingleColumn(reader.get(0, scanKeyBytes("scan-ro", 400))));
                try (ReadOptions readOptions = ReadOptions.forColumn(0)) {
                    assertArrayEquals(
                            valueBytes("scan-ro-v0", 400),
                            requiredSingleColumn(
                                    reader.getWithOptions(
                                            0, scanKeyBytes("scan-ro", 400), readOptions)));
                }
                try (ReadOptions readOptions = ReadOptions.forColumns(0, 1)) {
                    byte[][] columns =
                            reader.getWithOptions(0, scanKeyBytes("scan-ro", 400), readOptions);
                    assertNotNull(columns);
                    assertEquals(2, columns.length);
                    assertArrayEquals(valueBytes("scan-ro-v0", 400), columns[0]);
                    assertArrayEquals(valueBytes("scan-ro-v1", 400), columns[1]);
                }
                try (ScanOptions options =
                                new ScanOptions().readAheadBytes(128 * 1024).columns(0, 1);
                        ScanCursor cursor =
                                reader.scanWithOptions(
                                        0,
                                        scanKeyBytes("scan-ro", 400),
                                        scanKeyBytes("scan-ro", 900),
                                        options)) {
                    int rows = 0;
                    String first = null;
                    String last = null;
                    for (ScanCursor.Entry entry : cursor) {
                        String key = new String(entry.key, StandardCharsets.UTF_8);
                        assertEquals(2, entry.columns.length);
                        String value0 = new String(entry.columns[0], StandardCharsets.UTF_8);
                        String value1 = new String(entry.columns[1], StandardCharsets.UTF_8);
                        if (first == null) {
                            first = key + "|" + value0 + "|" + value1;
                        }
                        last = key + "|" + value0 + "|" + value1;
                        rows++;
                    }
                    assertEquals(500, rows);
                    assertEquals(
                            scanKeyString("scan-ro", 400)
                                    + "|scan-ro-v0-value-400-payload|scan-ro-v1-value-400-payload",
                            first);
                    assertEquals(
                            scanKeyString("scan-ro", 899)
                                    + "|scan-ro-v0-value-899-payload|scan-ro-v1-value-899-payload",
                            last);
                }
            }
        }
    }

    @Test
    void rawScanApisSupportOpenEndedBounds() throws IOException {
        Path dataDir = Files.createTempDirectory("cobble-java-open-scan-bounds-");
        Config config = new Config().addVolume(dataDir.toString()).numColumns(1).totalBuckets(1);
        Path configPath = writeConfigFile(dataDir, config);

        try (Db db = Db.open(config)) {
            for (int i = 0; i < 6; i++) {
                db.put(0, scanKeyBytes("open-bound", i), 0, valueBytes("open-bound-v", i));
            }

            try (ScanOptions options = ScanOptions.forColumns(0);
                    ScanCursor cursor =
                            db.scanWithOptions(0, scanKeyBytes("open-bound", 2), null, options)) {
                List<String> keys = new ArrayList<>();
                for (ScanCursor.Entry entry : cursor) {
                    keys.add(new String(entry.key, StandardCharsets.UTF_8));
                    assertEquals(1, entry.columns.length);
                }
                assertEquals(4, keys.size());
                assertEquals(scanKeyString("open-bound", 2), keys.get(0));
                assertEquals(scanKeyString("open-bound", 5), keys.get(3));
            }

            ShardSnapshot shardSnapshot = db.snapshot();
            assertTrue(db.retainSnapshot(shardSnapshot.snapshotId));
            try (ReadOnlyDb readOnlyDb =
                            ReadOnlyDb.open(
                                    configPath.toString(), shardSnapshot.snapshotId, db.id());
                    ScanOptions options = ScanOptions.forColumns(0);
                    ScanCursor cursor =
                            readOnlyDb.scanWithOptions(
                                    0, null, scanKeyBytes("open-bound", 3), options)) {
                List<String> keys = new ArrayList<>();
                for (ScanCursor.Entry entry : cursor) {
                    keys.add(new String(entry.key, StandardCharsets.UTF_8));
                    assertEquals(1, entry.columns.length);
                }
                assertEquals(3, keys.size());
                assertEquals(scanKeyString("open-bound", 0), keys.get(0));
                assertEquals(scanKeyString("open-bound", 2), keys.get(2));
            }
        }
    }

    @Test
    void rawColumnFamilyApisAcrossDbReadOnlyAndReader() throws IOException {
        Path dataDir = Files.createTempDirectory("cobble-java-raw-cf-");
        Config config = new Config().addVolume(dataDir.toString()).numColumns(1).totalBuckets(1);
        Path configPath = writeConfigFile(dataDir, config);

        try (Db db = Db.open(config)) {
            Schema schema = db.updateSchema().addColumn("metrics", 0, null, null).commit();
            assertEquals(Integer.valueOf(0), schema.columnFamilyIds.get("default"));
            assertEquals(Integer.valueOf(1), schema.columnFamilyIds.get("metrics"));
            assertEquals(
                    MergeOperatorType.BYTES.operatorId(), schema.mergeOperatorId("metrics", 0));
            assertNotNull(schema.columnFamily("metrics"));
            assertEquals(1, schema.columnFamily("metrics").numColumns);

            for (int i = 0; i < 7; i++) {
                byte[] key = scanKeyBytes("raw-cf", i);
                byte[] value = valueBytes("raw-cf-v", i);
                if (i % 2 == 0) {
                    db.put(0, key, "metrics", 0, value);
                } else {
                    try (WriteOptions options = WriteOptions.withColumnFamily("metrics")) {
                        db.putWithOptions(0, key, 0, value, options);
                    }
                }
            }

            assertArrayEquals(
                    valueBytes("raw-cf-v", 3), db.get(0, scanKeyBytes("raw-cf", 3), "metrics", 0));
            try (ReadOptions options = ReadOptions.forColumnInFamily("metrics", 0)) {
                assertArrayEquals(
                        valueBytes("raw-cf-v", 4),
                        requiredSingleColumn(
                                db.getWithOptions(0, scanKeyBytes("raw-cf", 4), options)));
            }
            try (ScanOptions options = ScanOptions.forColumns(0).columnFamily("metrics");
                    ScanCursor cursor =
                            db.scanWithOptions(
                                    0,
                                    scanKeyBytes("raw-cf", 0),
                                    scanKeyBytes("raw-cf", 7),
                                    options)) {
                int rows = 0;
                for (ScanCursor.Entry entry : cursor) {
                    assertEquals(1, entry.columns.length);
                    assertArrayEquals(valueBytes("raw-cf-v", rows), entry.columns[0]);
                    rows++;
                }
                assertEquals(7, rows);
            }

            try (WriteOptions options = WriteOptions.withColumnFamily("metrics")) {
                db.deleteWithOptions(0, scanKeyBytes("raw-cf", 0), 0, options);
            }
            db.delete(0, scanKeyBytes("raw-cf", 1), "metrics", 0);
            assertNull(db.get(0, scanKeyBytes("raw-cf", 0), "metrics", 0));
            assertNull(db.get(0, scanKeyBytes("raw-cf", 1), "metrics", 0));

            ShardSnapshot shardSnapshot = db.snapshot();
            assertTrue(db.retainSnapshot(shardSnapshot.snapshotId));
            try (ReadOnlyDb readOnlyDb =
                            ReadOnlyDb.open(
                                    configPath.toString(), shardSnapshot.snapshotId, db.id());
                    ScanCursor cursor =
                            readOnlyDb.scan(
                                    0,
                                    scanKeyBytes("raw-cf", 0),
                                    scanKeyBytes("raw-cf", 7),
                                    "metrics")) {
                assertArrayEquals(
                        valueBytes("raw-cf-v", 2),
                        readOnlyDb.get(0, scanKeyBytes("raw-cf", 2), "metrics", 0));
                int rows = 0;
                for (ScanCursor.Entry ignored : cursor) {
                    rows++;
                }
                assertEquals(5, rows);
            }

            try (DbCoordinator coordinator = DbCoordinator.open(configPath.toString())) {
                coordinator.materializeGlobalSnapshot(
                        1, shardSnapshot.snapshotId, Collections.singletonList(shardSnapshot));
            }

            try (Reader reader = Reader.openCurrent(configPath.toString());
                    ScanCursor cursor =
                            reader.scan(
                                    0,
                                    scanKeyBytes("raw-cf", 0),
                                    scanKeyBytes("raw-cf", 7),
                                    "metrics")) {
                assertArrayEquals(
                        valueBytes("raw-cf-v", 6),
                        reader.get(0, scanKeyBytes("raw-cf", 6), "metrics", 0));
                int rows = 0;
                for (ScanCursor.Entry ignored : cursor) {
                    rows++;
                }
                assertEquals(5, rows);
            }
        }
    }

    @Test
    void directDeletesRespectBufferBoundsAndColumnFamily(@TempDir Path dir) {
        Config config = new Config().addVolume(dir.toString()).numColumns(1).totalBuckets(2);
        try (Db db = Db.open(config);
                WriteOptions options = WriteOptions.withColumnFamily("metrics")) {
            db.updateSchema().addColumn("metrics", 0, null, null).commit();
            byte[] first = {1};
            byte[] second = {2};
            db.put(0, first, 0, first);
            db.put(0, first, "metrics", 0, first);
            db.put(1, first, "metrics", 0, first);
            db.put(0, second, "metrics", 0, second);
            ByteBuffer key = ByteBuffer.allocateDirect(3).put(first).put(second);
            assertThrows(
                    IllegalArgumentException.class,
                    () -> db.deleteDirectWithOptions(0, ByteBuffer.wrap(first), 1, 0, options));
            assertThrows(
                    IllegalArgumentException.class,
                    () -> db.deleteDirectWithOptions(0, key, 4, 0, options));
            db.deleteDirectWithOptions(0, key, 1, 0, options);
            assertEquals(2, key.position());
            assertNull(db.get(0, first, "metrics", 0));
            assertArrayEquals(first, db.get(0, first, 0));
            assertArrayEquals(first, db.get(1, first, "metrics", 0));

            DirectDeleteBatch batch = new DirectDeleteBatch(0);
            assertThrows(
                    IllegalArgumentException.class, () -> batch.delete(ByteBuffer.wrap(first), 1));
            assertThrows(IllegalArgumentException.class, () -> batch.delete(key, 4));
            assertThrows(
                    NullPointerException.class,
                    () -> db.deleteDirectBatchWithOptions(0, 0, null, options));
            db.deleteDirectBatchWithOptions(0, 0, batch, options);
            assertArrayEquals(second, db.get(0, second, "metrics", 0));
            key.put(0, second[0]).put(1, first[0]);
            ((Buffer) key).position(1).limit(2);
            batch.delete(key, 1);
            assertEquals(1, key.position());
            assertEquals(2, key.limit());
            key.put(0, (byte) 9);
            batch.delete(first);
            batch.delete(first);
            assertEquals(3, batch.size());
            db.deleteDirectBatchWithOptions(0, 0, batch, options);
            assertNull(db.get(0, second, "metrics", 0));
            assertArrayEquals(first, db.get(0, first, 0));
            batch.clear();
            batch.delete(first);
            db.deleteDirectBatchWithOptions(0, 0, batch, null);
            assertNull(db.get(0, first, 0));
        }
    }

    @Test
    void dbDirectBufferApisReturnExpectedBuffers() throws IOException {
        Path dataDir = Files.createTempDirectory("cobble-java-direct-raw-");
        Config config = new Config().addVolume(dataDir.toString()).numColumns(2).totalBuckets(1);

        byte[] key = "direct-key".getBytes(StandardCharsets.UTF_8);
        byte[] smallValue = "small-direct-value".getBytes(StandardCharsets.UTF_8);
        byte[] largeValue = largeValueBytes("large-direct-value", 1, 4096);

        try (Db db = Db.open(config)) {
            db.put(0, key, 0, smallValue);
            db.put(0, key, 1, largeValue);

            ByteBuffer ioBuffer = ByteBuffer.allocateDirect(2048);
            ((Buffer) ioBuffer).clear();
            ioBuffer.put(key);
            try (ReadOptions options = ReadOptions.forColumns(0)) {
                ByteBuffer encoded =
                        db.getEncodedDirectWithOptions(0, ioBuffer, key.length, options);
                assertNotNull(encoded);
                assertTrue(encoded.isDirect());
                assertTrue(encoded.limit() > 0);
            }

            ByteBuffer smallIoBuffer = ByteBuffer.allocateDirect(64);
            ((Buffer) smallIoBuffer).clear();
            smallIoBuffer.put(key);
            try (ReadOptions options = ReadOptions.forColumns(0, 1)) {
                ByteBuffer encoded =
                        db.getEncodedDirectWithOptions(0, smallIoBuffer, key.length, options);
                assertNotNull(encoded);
                assertNotSame(smallIoBuffer, encoded);
                assertTrue(encoded.isDirect());
                assertTrue(encoded.limit() > smallIoBuffer.capacity());
            }

            try (ReadOptions options = ReadOptions.forColumns(0, 1)) {
                ByteBuffer[] columns = db.getDirectWithOptions(0, key, options);
                assertNotNull(columns);
                assertEquals(2, columns.length);
                assertNotNull(columns[0]);
                assertNotNull(columns[1]);
                assertArrayEquals(smallValue, readDirectBytes(columns[0]));
                assertArrayEquals(largeValue, readDirectBytes(columns[1]));
            }

            ByteBuffer keyBuffer = ByteBuffer.allocateDirect(key.length);
            ((Buffer) keyBuffer).clear();
            keyBuffer.put(key);
            ((Buffer) keyBuffer).flip();
            try (ReadOptions options = ReadOptions.forColumns(0, 1)) {
                ByteBuffer[] columns = db.getDirectWithOptions(0, keyBuffer, options);
                assertNotNull(columns);
                assertEquals(2, columns.length);
                assertArrayEquals(smallValue, readDirectBytes(columns[0]));
                assertArrayEquals(largeValue, readDirectBytes(columns[1]));
            }

            ByteBuffer paddedKeyBuffer = ByteBuffer.allocateDirect(key.length + 32);
            ((Buffer) paddedKeyBuffer).clear();
            paddedKeyBuffer.put(key);
            paddedKeyBuffer.put((byte) 'x');
            ((Buffer) paddedKeyBuffer).position(paddedKeyBuffer.capacity());
            try (ReadOptions options = ReadOptions.forColumns(0, 1)) {
                ByteBuffer[] columns =
                        db.getDirectWithOptions(0, paddedKeyBuffer, key.length, options);
                assertNotNull(columns);
                assertEquals(2, columns.length);
                assertArrayEquals(smallValue, readDirectBytes(columns[0]));
                assertArrayEquals(largeValue, readDirectBytes(columns[1]));
            }
        }
    }

    @Test
    void rawDirectRowsKeepOwnersAndOverflowResultsIndependent() throws Exception {
        Config config =
                new Config()
                        .addVolume(Files.createTempDirectory("cobble-raw-direct-owner-").toString())
                        .numColumns(2)
                        .totalBuckets(1);
        byte[] otherKey = new byte[] {2};
        byte[] otherValue = new byte[8192];
        Arrays.fill(otherValue, (byte) 9);
        Field ownerField = DirectEncodedRow.class.getDeclaredField("owner");
        ownerField.setAccessible(true);
        try (Db db = Db.open(config);
                ReadOptions options = ReadOptions.forColumns(0, 1)) {
            db.put(0, otherKey, 0, otherValue);
            byte[] smallKey = new byte[] {3};
            db.put(0, smallKey, 0, new byte[] {4});
            DirectEncodedRow closed = db.getDirectEncodedRowWithOptions(0, smallKey, options);
            closed.close();
            closed.close();
            try (DirectEncodedRow first = db.getDirectEncodedRowWithOptions(0, smallKey, options);
                    DirectEncodedRow second =
                            db.getDirectEncodedRowWithOptions(0, smallKey, options)) {
                assertNotSame(
                        ownerField.get(first),
                        ownerField.get(second),
                        "repeated close must not return the same buffer to the pool twice");
            }
            // Cover both JNI overflow and the temporary buffer allocated for a large key.
            for (int keyLength : new int[] {1, 8192}) {
                byte[] key = new byte[keyLength];
                Arrays.fill(key, (byte) 1);
                byte[] value = new byte[4096];
                Arrays.fill(value, (byte) 3);
                db.put(0, key, 0, value);
                ByteBuffer directKey = directBufferOf(key).asReadOnlyBuffer();
                ((Buffer) directKey).position(key.length);
                for (int overload = 0; overload < 3; overload++) {
                    try (DirectEncodedRow row =
                                    overload == 0
                                            ? db.getDirectEncodedRowWithOptions(0, key, options)
                                            : overload == 1
                                                    ? db.getDirectEncodedRowWithOptions(
                                                            0, directKey, options)
                                                    : db.getDirectEncodedRowWithOptions(
                                                            0, directKey, key.length, options);
                            DirectColumns columns =
                                    db.getDirectColumnsWithOptions(0, key, options);
                            DirectEncodedRow other =
                                    db.getDirectEncodedRowWithOptions(0, otherKey, options)) {
                        assertEquals(2, row.size());
                        assertTrue(row.isNull(1));
                        ByteBuffer owner = (ByteBuffer) ownerField.get(row);
                        assertNotNull(owner);
                        assertArrayEquals(
                                otherValue,
                                other.decodeColumn(0, DbBindingTest::readInputStreamBytes));
                        assertArrayEquals(value, readDirectBytes(columns.get(0)));
                        assertArrayEquals(
                                value,
                                row.decodeColumn(
                                        0,
                                        input -> {
                                            assertTrue(Thread.holdsLock(owner));
                                            System.gc();
                                            return readInputStreamBytes(input);
                                        }));
                        assertFalse(Thread.holdsLock(owner));
                    }
                    assertEquals(key.length, directKey.position());
                    assertEquals(key.length, directKey.limit());
                }
                ByteBuffer io = directBufferOf(key);
                ByteBuffer encoded = db.getEncodedDirectWithOptions(0, io, key.length, options);
                try (DirectColumns other = db.getDirectColumnsWithOptions(0, otherKey, options);
                        DirectColumns columns =
                                DirectColumns.decode(encoded, encoded.remaining(), null)) {
                    assertArrayEquals(otherValue, readDirectBytes(other.get(0)));
                    assertArrayEquals(value, readDirectBytes(columns.get(0)));
                }
            }
        }
    }

    @Test
    void overflowLeasesReuseOneSlotOnlyAfterCloseOnTheClosingThread() throws Exception {
        Config config =
                new Config()
                        .addVolume(Files.createTempDirectory("cobble-overflow-pool-").toString())
                        .numColumns(1)
                        .totalBuckets(1);
        Field owner = DirectEncodedRow.class.getDeclaredField("owner");
        owner.setAccessible(true);
        ExecutorService firstThread = Executors.newSingleThreadExecutor();
        ExecutorService secondThread = Executors.newSingleThreadExecutor();
        try (Db db = Db.open(config)) {
            byte[] key = new byte[] {1};
            byte[] value = new byte[8192];
            Arrays.fill(value, (byte) 7);
            db.put(0, key, 0, value);
            firstThread
                    .submit(
                            () -> {
                                DirectEncodedRow first =
                                        db.getDirectEncodedRowWithOptions(0, key, null);
                                ByteBuffer firstBuffer = (ByteBuffer) owner.get(first);
                                ((Buffer) firstBuffer).limit(1);
                                firstBuffer.order(ByteOrder.LITTLE_ENDIAN);
                                first.close();
                                try (DirectEncodedRow reused =
                                                db.getDirectEncodedRowWithOptions(0, key, null);
                                        DirectEncodedRow nested =
                                                db.getDirectEncodedRowWithOptions(0, key, null)) {
                                    assertSame(firstBuffer, owner.get(reused));
                                    assertEquals(ByteOrder.BIG_ENDIAN, firstBuffer.order());
                                    assertEquals(firstBuffer.capacity(), firstBuffer.limit());
                                    assertNotSame(owner.get(reused), owner.get(nested));
                                    first.close(); // Must not return the live reused lease again.
                                    assertArrayEquals(
                                            value,
                                            reused.decodeColumn(
                                                    0, DbBindingTest::readInputStreamBytes));
                                    ByteBuffer nestedBuffer = (ByteBuffer) owner.get(nested);
                                    nested.close();
                                    reused.close(); // Full slot must keep nestedBuffer, not reused.
                                    try (DirectEncodedRow next =
                                            db.getDirectEncodedRowWithOptions(0, key, null)) {
                                        assertSame(nestedBuffer, owner.get(next));
                                    }
                                }
                                DirectEncodedRow migrating =
                                        db.getDirectEncodedRowWithOptions(0, key, null);
                                ByteBuffer migratingBuffer = (ByteBuffer) owner.get(migrating);
                                secondThread
                                        .submit(
                                                () -> {
                                                    migrating.close();
                                                    try (DirectEncodedRow next =
                                                            db.getDirectEncodedRowWithOptions(
                                                                    0, key, null)) {
                                                        assertSame(
                                                                migratingBuffer, owner.get(next));
                                                    }
                                                    return null;
                                                })
                                        .get();
                                try (DirectEncodedRow isolated =
                                        db.getDirectEncodedRowWithOptions(0, key, null)) {
                                    assertNotSame(migratingBuffer, owner.get(isolated));
                                }
                                return null;
                            })
                    .get();
        } finally {
            firstThread.shutdownNow();
            secondThread.shutdownNow();
        }
    }

    @Test
    void rawCursorReturnsReplacedOverflowAndRetainsCurrentUntilClose() throws Exception {
        Config config =
                new Config()
                        .addVolume(Files.createTempDirectory("cobble-overflow-cursor-").toString())
                        .numColumns(1)
                        .totalBuckets(1);
        Field io = DirectScanCursor.class.getDeclaredField("ioBuffer");
        io.setAccessible(true);
        Field owner = DirectEncodedRow.class.getDeclaredField("owner");
        owner.setAccessible(true);
        ExecutorService thread = Executors.newSingleThreadExecutor();
        try (Db db = Db.open(config)) {
            db.put(0, new byte[] {1}, 0, new byte[4096]);
            db.put(0, new byte[] {2}, 0, new byte[8192]);
            thread.submit(
                            () -> {
                                DirectScanCursor cursor =
                                        db.scanDirectWithOptions(0, null, 0, null, 0, null);
                                assertNotNull(cursor.nextEntry());
                                ByteBuffer replaced = (ByteBuffer) io.get(cursor);
                                assertNotNull(cursor.nextEntry());
                                ByteBuffer current = (ByteBuffer) io.get(cursor);
                                assertNotSame(replaced, current);
                                try (DirectEncodedRow point =
                                        db.getDirectEncodedRowWithOptions(
                                                0, new byte[] {1}, null)) {
                                    assertSame(replaced, owner.get(point));
                                    assertNull(cursor.nextEntry());
                                    assertNull(cursor.nextEntry());
                                    cursor.close();
                                    cursor.close();
                                    try (DirectEncodedRow after =
                                            db.getDirectEncodedRowWithOptions(
                                                    0, new byte[] {2}, null)) {
                                        assertSame(current, owner.get(after));
                                        assertNotSame(owner.get(point), owner.get(after));
                                    }
                                }
                                return null;
                            })
                    .get();
        } finally {
            thread.shutdownNow();
        }
    }

    @Test
    void directColumnsReturnOverflowOnPointAndBatchDecodeFailure() throws Exception {
        Config config =
                new Config()
                        .addVolume(Files.createTempDirectory("cobble-overflow-decode-").toString())
                        .numColumns(1)
                        .totalBuckets(1);
        Field owner = DirectEncodedRow.class.getDeclaredField("owner");
        owner.setAccessible(true);
        ExecutorService thread = Executors.newSingleThreadExecutor();
        try (Db db = Db.open(config)) {
            byte[] key = new byte[] {1};
            db.put(0, key, 0, new byte[8192]);
            thread.submit(
                            () -> {
                                ByteBuffer malformed = ByteBuffer.allocateDirect(16384);
                                DirectColumns.Reader reader =
                                        new DirectColumns.Reader() {
                                            public int read(int bucket, ByteBuffer io, int length) {
                                                return -8;
                                            }

                                            public ByteBuffer takeOverflowBuffer() {
                                                return malformed;
                                            }
                                        };
                                assertThrows(
                                        IllegalStateException.class,
                                        () -> DirectColumns.read(reader, 0, key));
                                try (DirectEncodedRow held =
                                        db.getDirectEncodedRowWithOptions(0, key, null)) {
                                    assertSame(malformed, owner.get(held));
                                    ByteBuffer batch = ByteBuffer.allocateDirect(16384);
                                    batch.putInt(1)
                                            .putInt(10)
                                            .putInt(1)
                                            .put((byte) 1)
                                            .putInt(1)
                                            .put((byte) 4);
                                    DirectColumns.BatchReader batchReader =
                                            new DirectColumns.BatchReader() {
                                                public int read(ByteBuffer io) {
                                                    return -18;
                                                }

                                                public ByteBuffer takeOverflowBuffer() {
                                                    return batch;
                                                }
                                            };
                                    RuntimeException failure =
                                            new RuntimeException("decoder failure");
                                    assertSame(
                                            failure,
                                            assertThrows(
                                                    RuntimeException.class,
                                                    () ->
                                                            DirectColumns.readBatch(
                                                                    batchReader,
                                                                    new int[] {0},
                                                                    new byte[][] {key},
                                                                    (index, columns) -> {
                                                                        assertArrayEquals(
                                                                                new byte[] {4},
                                                                                readDirectBytes(
                                                                                        columns.get(
                                                                                                0)));
                                                                        throw failure;
                                                                    })));
                                    try (DirectEncodedRow next =
                                            db.getDirectEncodedRowWithOptions(0, key, null)) {
                                        assertSame(batch, owner.get(next));
                                        assertNotSame(owner.get(held), owner.get(next));
                                    }
                                }
                                return null;
                            })
                    .get();
        } finally {
            thread.shutdownNow();
        }
    }

    @Test
    void dbDirectColumnViewsHandleFitAndOverflow() throws IOException {
        Path dataDir = Files.createTempDirectory("cobble-java-direct-raw-view-");
        Config config = new Config().addVolume(dataDir.toString()).numColumns(2).totalBuckets(1);

        byte[] key = "direct-view-key".getBytes(StandardCharsets.UTF_8);
        byte[] smallValue = "small-direct-view".getBytes(StandardCharsets.UTF_8);
        byte[] largeValue = largeValueBytes("large-direct-view", 1, 4096);

        try (Db db = Db.open(config)) {
            db.put(0, key, 0, smallValue);
            db.put(0, key, 1, largeValue);

            try (ReadOptions options = ReadOptions.forColumns(0, 1);
                    DirectColumns columns = db.getDirectColumnsWithOptions(0, key, options)) {
                assertNotNull(columns);
                assertEquals(2, columns.size());
                assertArrayEquals(smallValue, readDirectBytes(columns.get(0)));
                assertArrayEquals(largeValue, readDirectBytes(columns.get(1)));
            }

            try (ReadOptions options = ReadOptions.forColumns(0, 1);
                    DirectEncodedRow row = db.getDirectEncodedRowWithOptions(0, key, options)) {
                assertNotNull(row);
                assertEquals(2, row.size());
                assertArrayEquals(
                        smallValue, row.decodeColumn(0, DbBindingTest::readInputStreamBytes));
                assertArrayEquals(
                        largeValue, row.decodeColumn(1, DbBindingTest::readInputStreamBytes));
            }

            ByteBuffer keyBuffer = ByteBuffer.allocateDirect(key.length);
            ((Buffer) keyBuffer).clear();
            keyBuffer.put(key);
            ((Buffer) keyBuffer).flip();
            try (ReadOptions options = ReadOptions.forColumns(0, 1);
                    DirectColumns columns = db.getDirectColumnsWithOptions(0, keyBuffer, options)) {
                assertNotNull(columns);
                assertEquals(2, columns.size());
                assertArrayEquals(smallValue, readDirectBytes(columns.get(0)));
                assertArrayEquals(largeValue, readDirectBytes(columns.get(1)));
            }

            try (ReadOptions options = ReadOptions.forColumns(0, 1);
                    DirectEncodedRow row =
                            db.getDirectEncodedRowWithOptions(0, keyBuffer, key.length, options)) {
                assertNotNull(row);
                assertEquals(2, row.size());
                assertArrayEquals(
                        smallValue, row.decodeColumn(0, DbBindingTest::readInputStreamBytes));
                assertArrayEquals(
                        largeValue, row.decodeColumn(1, DbBindingTest::readInputStreamBytes));
            }

            ByteBuffer paddedKeyBuffer = ByteBuffer.allocateDirect(key.length + 32);
            ((Buffer) paddedKeyBuffer).clear();
            paddedKeyBuffer.put(key);
            paddedKeyBuffer.put((byte) 'x');
            ((Buffer) paddedKeyBuffer).position(paddedKeyBuffer.capacity());
            try (ReadOptions options = ReadOptions.forColumns(0, 1);
                    DirectColumns columns =
                            db.getDirectColumnsWithOptions(
                                    0, paddedKeyBuffer, key.length, options)) {
                assertNotNull(columns);
                assertEquals(2, columns.size());
                assertArrayEquals(smallValue, readDirectBytes(columns.get(0)));
                assertArrayEquals(largeValue, readDirectBytes(columns.get(1)));
            }
        }
    }

    @Test
    void dbDirectScanCursorHandlesFitAndOverflow() throws IOException {
        Path dataDir = Files.createTempDirectory("cobble-java-direct-raw-scan-");
        Config config = new Config().addVolume(dataDir.toString()).numColumns(2).totalBuckets(1);

        try (Db db = Db.open(config)) {
            for (int i = 0; i < 8; i++) {
                byte[] key =
                        String.format("direct-raw-scan-%02d", i).getBytes(StandardCharsets.UTF_8);
                byte[] value0 =
                        i == 4 || i == 5
                                ? largeValueBytes("direct-raw-scan-large", i, 4096)
                                : ("direct-raw-scan-value-" + i).getBytes(StandardCharsets.UTF_8);
                byte[] value1 = ("direct-raw-scan-side-" + i).getBytes(StandardCharsets.UTF_8);
                db.put(0, key, 0, value0);
                db.put(0, key, 1, value1);
            }

            try (ScanOptions options = new ScanOptions().columns(0, 1);
                    DirectScanCursor retainedCursor =
                            db.scanDirectWithOptions(
                                    0,
                                    "direct-raw-scan-04".getBytes(StandardCharsets.UTF_8),
                                    "direct-raw-scan-05".getBytes(StandardCharsets.UTF_8),
                                    options);
                    DirectScanCursor otherCursor =
                            db.scanDirectWithOptions(
                                    0,
                                    "direct-raw-scan-05".getBytes(StandardCharsets.UTF_8),
                                    "direct-raw-scan-06".getBytes(StandardCharsets.UTF_8),
                                    options)) {
                DirectScanEntry retained = retainedCursor.nextEntry();
                assertNotNull(retained);
                ByteBuffer retainedValue = retained.columnsView().get(0);
                assertNotNull(otherCursor.nextEntry());
                assertArrayEquals(
                        largeValueBytes("direct-raw-scan-large", 4, 4096),
                        readDirectBytes(retainedValue));
            }

            byte[] start = "direct-raw-scan-02".getBytes(StandardCharsets.UTF_8);
            byte[] end = "direct-raw-scan-07".getBytes(StandardCharsets.UTF_8);
            ByteBuffer startBuffer = ByteBuffer.allocateDirect(start.length + 8);
            ByteBuffer endBuffer = ByteBuffer.allocateDirect(end.length + 8);
            ((Buffer) startBuffer).clear();
            startBuffer.put(start);
            ((Buffer) endBuffer).clear();
            endBuffer.put(end);

            try (ScanOptions options = new ScanOptions().columns(0, 1);
                    DirectScanCursor cursor =
                            db.scanDirectWithOptions(
                                    0, startBuffer, start.length, endBuffer, end.length, options)) {
                List<byte[]> seenKeys = new ArrayList<>();
                List<byte[]> seenValue0 = new ArrayList<>();
                List<byte[]> seenValue1 = new ArrayList<>();
                for (DirectScanEntry entry : cursor) {
                    assertEquals(0, entry.getBucket());
                    seenKeys.add(readDirectBytes(entry.getKey()));
                    seenValue0.add(entry.decodeColumn(0, DbBindingTest::readInputStreamBytes));
                    seenValue1.add(entry.decodeColumn(1, DbBindingTest::readInputStreamBytes));
                }

                assertEquals(5, seenKeys.size());
                for (int i = 0; i < seenKeys.size(); i++) {
                    int expected = i + 2;
                    assertArrayEquals(
                            String.format("direct-raw-scan-%02d", expected)
                                    .getBytes(StandardCharsets.UTF_8),
                            seenKeys.get(i));
                    byte[] expectedValue0 =
                            expected == 4 || expected == 5
                                    ? largeValueBytes("direct-raw-scan-large", expected, 4096)
                                    : ("direct-raw-scan-value-" + expected)
                                            .getBytes(StandardCharsets.UTF_8);
                    assertArrayEquals(expectedValue0, seenValue0.get(i));
                    assertArrayEquals(
                            ("direct-raw-scan-side-" + expected).getBytes(StandardCharsets.UTF_8),
                            seenValue1.get(i));
                }
            }
        }
    }

    @Test
    void dbDirectScanCursorSupportsOpenEndedBounds() throws IOException {
        Path dataDir = Files.createTempDirectory("cobble-java-direct-open-scan-");
        Config config = new Config().addVolume(dataDir.toString()).numColumns(1).totalBuckets(1);

        try (Db db = Db.open(config)) {
            for (int i = 0; i < 5; i++) {
                byte[] key =
                        String.format("direct-open-scan-%02d", i).getBytes(StandardCharsets.UTF_8);
                db.put(0, key, 0, ("direct-open-value-" + i).getBytes(StandardCharsets.UTF_8));
            }

            byte[] start = "direct-open-scan-02".getBytes(StandardCharsets.UTF_8);
            ByteBuffer startBuffer = ByteBuffer.allocateDirect(start.length + 8);
            ((Buffer) startBuffer).clear();
            startBuffer.put(start);

            try (ScanOptions options = new ScanOptions().columns(0);
                    DirectScanCursor cursor =
                            db.scanDirectWithOptions(
                                    0, startBuffer, start.length, null, 0, options)) {
                List<String> keys = new ArrayList<>();
                for (DirectScanEntry entry : cursor) {
                    keys.add(new String(readDirectBytes(entry.getKey()), StandardCharsets.UTF_8));
                    int expectedIndex = keys.size() + 1;
                    assertArrayEquals(
                            ("direct-open-value-" + expectedIndex).getBytes(StandardCharsets.UTF_8),
                            entry.decodeColumn(0, DbBindingTest::readInputStreamBytes));
                }
                assertEquals(3, keys.size());
                assertEquals("direct-open-scan-02", keys.get(0));
                assertEquals("direct-open-scan-04", keys.get(2));
            }
        }
    }

    @Test
    void rawDirectApisNullOptionsAndEntryTraversal() throws IOException {
        Path dataDir = Files.createTempDirectory("cobble-java-direct-raw-null-opt-");
        Config config = new Config().addVolume(dataDir.toString()).numColumns(2).totalBuckets(1);

        try (Db db = Db.open(config)) {
            for (int i = 0; i < 3; i++) {
                byte[] key =
                        String.format("direct-null-scan-%02d", i).getBytes(StandardCharsets.UTF_8);
                db.put(0, key, 0, ("value-a-" + i).getBytes(StandardCharsets.UTF_8));
                db.put(0, key, 1, ("value-b-" + i).getBytes(StandardCharsets.UTF_8));
            }

            byte[] midKey = "direct-null-scan-01".getBytes(StandardCharsets.UTF_8);
            try (DirectColumns columns =
                    db.getDirectColumnsWithOptions(0, midKey, (ReadOptions) null)) {
                assertNotNull(columns);
                assertEquals(2, columns.size());
                assertArrayEquals(
                        "value-a-1".getBytes(StandardCharsets.UTF_8),
                        readDirectBytes(columns.get(0)));
                assertArrayEquals(
                        "value-b-1".getBytes(StandardCharsets.UTF_8),
                        readDirectBytes(columns.get(1)));
            }

            byte[] start = "direct-null-scan-00".getBytes(StandardCharsets.UTF_8);
            byte[] end = "direct-null-scan-03".getBytes(StandardCharsets.UTF_8);
            ByteBuffer startBuffer = ByteBuffer.allocateDirect(start.length + 8);
            ByteBuffer endBuffer = ByteBuffer.allocateDirect(end.length + 8);
            ((Buffer) startBuffer).clear();
            startBuffer.put(start);
            ((Buffer) endBuffer).clear();
            endBuffer.put(end);

            try (DirectScanCursor cursor =
                    db.scanDirectWithOptions(
                            0, startBuffer, start.length, endBuffer, end.length, null)) {
                DirectScanEntry entry0 = cursor.nextEntry();
                assertNotNull(entry0);
                assertEquals(0, entry0.getBucket());
                assertArrayEquals(start, readDirectBytes(entry0.getKey()));
                assertArrayEquals(
                        "value-a-0".getBytes(StandardCharsets.UTF_8),
                        entry0.decodeColumn(0, DbBindingTest::readInputStreamBytes));

                DirectScanEntry entry1 = cursor.nextEntry();
                assertNotNull(entry1);
                assertEquals(0, entry1.getBucket());
                assertArrayEquals(
                        "value-b-1".getBytes(StandardCharsets.UTF_8),
                        entry1.decodeColumn(1, DbBindingTest::readInputStreamBytes));

                DirectScanEntry entry2 = cursor.nextEntry();
                assertNotNull(entry2);
                assertEquals(0, entry2.getBucket());
                assertArrayEquals(
                        "value-b-2".getBytes(StandardCharsets.UTF_8),
                        entry2.decodeColumn(1, DbBindingTest::readInputStreamBytes));

                assertNull(cursor.nextEntry());
            }
        }
    }

    @Test
    void rawDirectScanEntrySupportsNextEntryTraversal() throws IOException {
        Path dataDir = Files.createTempDirectory("cobble-java-direct-raw-encoded-scan-");
        Config config = new Config().addVolume(dataDir.toString()).numColumns(2).totalBuckets(1);

        try (Db db = Db.open(config)) {
            for (int i = 0; i < 5; i++) {
                byte[] key =
                        String.format("encoded-raw-scan-%02d", i).getBytes(StandardCharsets.UTF_8);
                db.put(0, key, 0, ("encoded-raw-value-a-" + i).getBytes(StandardCharsets.UTF_8));
                db.put(0, key, 1, ("encoded-raw-value-b-" + i).getBytes(StandardCharsets.UTF_8));
            }

            byte[] start = "encoded-raw-scan-00".getBytes(StandardCharsets.UTF_8);
            byte[] end = "encoded-raw-scan-05".getBytes(StandardCharsets.UTF_8);
            ByteBuffer startBuffer = ByteBuffer.allocateDirect(start.length + 8);
            ByteBuffer endBuffer = ByteBuffer.allocateDirect(end.length + 8);
            ((Buffer) startBuffer).clear();
            startBuffer.put(start);
            ((Buffer) endBuffer).clear();
            endBuffer.put(end);

            try (ScanOptions options = new ScanOptions().columns(0, 1);
                    DirectScanCursor cursor =
                            db.scanDirectWithOptions(
                                    0, startBuffer, start.length, endBuffer, end.length, options)) {
                List<String> seen = new ArrayList<>();
                while (true) {
                    DirectScanEntry entry = cursor.nextEntry();
                    if (entry == null) {
                        break;
                    }
                    assertEquals(0, entry.getBucket());
                    String keyString =
                            new String(readDirectBytes(entry.getKey()), StandardCharsets.UTF_8);
                    String valueA =
                            new String(
                                    entry.decodeColumn(0, DbBindingTest::readInputStreamBytes),
                                    StandardCharsets.UTF_8);
                    String valueB =
                            new String(
                                    entry.decodeColumn(1, DbBindingTest::readInputStreamBytes),
                                    StandardCharsets.UTF_8);
                    seen.add(keyString + "=" + valueA + "/" + valueB);
                }

                assertEquals(5, seen.size());
                assertEquals(
                        "encoded-raw-scan-00=encoded-raw-value-a-0/encoded-raw-value-b-0",
                        seen.get(0));
                assertEquals(
                        "encoded-raw-scan-04=encoded-raw-value-a-4/encoded-raw-value-b-4",
                        seen.get(4));
            }
        }
    }

    private static String nativeTableOptions(Db db, String tableName)
            throws NoSuchFieldException, IllegalAccessException {
        try (Table table = Table.open(db, tableName)) {
            Field state = Table.class.getDeclaredField("state");
            state.setAccessible(true);
            Field options = state.get(table).getClass().getDeclaredField("columnFamilyOptionsJson");
            options.setAccessible(true);
            return (String) options.get(state.get(table));
        }
    }

    private static void installColumnFamilyOptions(Db db, String family, String optionsJson)
            throws NoSuchMethodException, InvocationTargetException, IllegalAccessException {
        Method setOptions =
                SchemaBuilder.class.getDeclaredMethod(
                        "nativeSetColumnFamilyOptions", long.class, String.class, String.class);
        setOptions.setAccessible(true);
        try (SchemaBuilder builder = db.updateSchema()) {
            setOptions.invoke(null, builder.getNativeHandle(), family, optionsJson);
            builder.commit();
        }
    }

    private static ShardSnapshot awaitSnapshot(CompletableFuture<ShardSnapshot> future) {
        try {
            return future.get();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("interrupted while waiting snapshot future", e);
        } catch (ExecutionException e) {
            throw new IllegalStateException("snapshot future failed", e);
        }
    }

    private static Path writeConfigFile(Path dataDir, Config config) throws IOException {
        Files.createDirectories(dataDir);
        Path configPath = Files.createTempFile("cobble-java-config-", ".json");
        Files.write(configPath, config.toJson().getBytes(StandardCharsets.UTF_8));
        return configPath;
    }

    private static byte[] requiredSingleColumn(byte[][] columns) {
        if (columns == null) {
            return null;
        }
        if (columns.length == 0) {
            throw new IllegalStateException("expected at least one column, got 0");
        }
        return columns[0];
    }

    private static byte[] keyBytes(String prefix, int i) {
        return (prefix + "-k-" + i).getBytes(StandardCharsets.UTF_8);
    }

    private static byte[] scanKeyBytes(String prefix, int i) {
        return scanKeyString(prefix, i).getBytes(StandardCharsets.UTF_8);
    }

    private static String scanKeyString(String prefix, int i) {
        return String.format("%s-k-%05d", prefix, i);
    }

    private static byte[] valueBytes(String prefix, int i) {
        return (prefix + "-value-" + i + "-payload").getBytes(StandardCharsets.UTF_8);
    }

    private static byte[] largeValueBytes(String prefix, int i, int bytes) {
        if (bytes <= 0) {
            throw new IllegalArgumentException("bytes must be > 0");
        }
        byte[] value = new byte[bytes];
        byte[] marker = (prefix + "-" + i + "|").getBytes(StandardCharsets.UTF_8);
        int markerLength = Math.min(marker.length, value.length);
        System.arraycopy(marker, 0, value, 0, markerLength);
        byte fill = (byte) ('a' + (i % 26));
        for (int pos = markerLength; pos < value.length; pos++) {
            value[pos] = fill;
        }
        return value;
    }

    private static byte[] readDirectBytes(ByteBuffer buffer) {
        ByteBuffer copy = buffer.duplicate();
        byte[] bytes = new byte[copy.remaining()];
        copy.get(bytes);
        return bytes;
    }

    private static ByteBuffer directBufferOf(byte[] bytes) {
        ByteBuffer buffer = ByteBuffer.allocateDirect(bytes.length);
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

    @Test
    void singleDbSchemaUpdateAndCurrentSchema() throws IOException {
        Path dataDir = Files.createTempDirectory("cobble-java-schema-");
        Config config = new Config().addVolume(dataDir.toString()).numColumns(2).totalBuckets(1);

        try (SingleDb db = SingleDb.open(config)) {
            // Read initial schema
            Schema initial = db.currentSchema();
            assertEquals(0, initial.version);
            assertNotNull(initial.defaultColumnFamily());
            assertEquals(2, initial.defaultColumnFamily().numColumns);

            // Set column 0 to U32CounterMergeOperator via MergeOperatorType enum
            Schema updated =
                    db.updateSchema().setColumnOperator(0, MergeOperatorType.U32_COUNTER).commit();
            assertEquals(2, updated.defaultColumnFamily().numColumns);
            assertTrue(updated.version > initial.version);
            assertEquals(MergeOperatorType.U32_COUNTER.operatorId(), updated.mergeOperatorId(0));

            // Verify currentSchema reflects the update
            Schema current = db.currentSchema();
            assertEquals(updated.version, current.version);
            assertEquals(MergeOperatorType.U32_COUNTER.operatorId(), current.mergeOperatorId(0));

            Schema withMetrics = db.updateSchema().addColumn("metrics", 0, null, null).commit();
            assertEquals(Integer.valueOf(0), withMetrics.columnFamilyIds.get("default"));
            assertEquals(Integer.valueOf(1), withMetrics.columnFamilyIds.get("metrics"));
            assertNotNull(withMetrics.columnFamily("metrics"));
            assertEquals(1, withMetrics.columnFamily("metrics").numColumns);

            Schema metricsUpdated =
                    db.updateSchema()
                            .setColumnOperator("metrics", 0, MergeOperatorType.BYTES)
                            .commit();
            assertEquals(
                    MergeOperatorType.BYTES.operatorId(),
                    metricsUpdated.mergeOperatorId("metrics", 0));

            // Test merge with u32 counter operator
            byte[] key = "counter-key".getBytes(StandardCharsets.UTF_8);
            byte[] val5 = new byte[] {5, 0, 0, 0};
            byte[] val3 = new byte[] {3, 0, 0, 0};
            db.merge(0, key, 0, val5);
            db.merge(0, key, 0, val3);
            byte[] result = db.get(0, key, 0);
            assertNotNull(result);
            assertEquals(4, result.length);
            int sum =
                    (result[0] & 0xFF)
                            | ((result[1] & 0xFF) << 8)
                            | ((result[2] & 0xFF) << 16)
                            | ((result[3] & 0xFF) << 24);
            assertEquals(8, sum);

            // Add a column
            Schema added = db.updateSchema().addColumn(2, null, null).commit();
            assertEquals(3, added.defaultColumnFamily().numColumns);
            assertTrue(added.version > updated.version);

            // Delete a column
            Schema deleted = db.updateSchema().deleteColumn(2).commit();
            assertEquals(2, deleted.defaultColumnFamily().numColumns);
            assertTrue(deleted.version > added.version);
        }
    }

    @Test
    void dbSchemaUpdateAndCurrentSchema() throws IOException {
        Path dataDir = Files.createTempDirectory("cobble-java-db-schema-");
        Config config = new Config().addVolume(dataDir.toString()).numColumns(1).totalBuckets(1);

        try (Db db = Db.open(config)) {
            Schema initial = db.currentSchema();
            assertNotNull(initial.defaultColumnFamily());
            assertEquals(1, initial.defaultColumnFamily().numColumns);

            Schema updated =
                    db.updateSchema().setColumnOperator(0, MergeOperatorType.U64_COUNTER).commit();
            assertTrue(updated.version > initial.version);
            assertEquals(MergeOperatorType.U64_COUNTER.operatorId(), updated.mergeOperatorId(0));

            Schema current = db.currentSchema();
            assertEquals(updated.version, current.version);
        }
    }

    // ── structured SingleDb ───────────────────────────────────────────────────

    @Test
    void structuredSingleDbReadWriteAndSnapshot() throws IOException {
        Path dataDir = Files.createTempDirectory("cobble-java-structured-single-");
        Config config = new Config().addVolume(dataDir.toString()).numColumns(2).totalBuckets(1);

        try (io.cobble.structured.SingleDb db = io.cobble.structured.SingleDb.open(config)) {
            db.updateSchema().addBytesColumn(0).addBytesColumn(1).commit();
            // basic put / get
            int count = 100;
            for (int i = 0; i < count; i++) {
                byte[] key = scanKeyBytes("single-struct", i);
                byte[] value = valueBytes("single-struct-v", i);
                db.put(0, key, 0, value);
            }

            for (int i = 0; i < count; i++) {
                byte[] key = scanKeyBytes("single-struct", i);
                Row row = db.get(0, key);
                assertNotNull(row);
                assertArrayEquals(valueBytes("single-struct-v", i), row.getBytes(0));
            }

            // typed put with ColumnValue
            byte[] mergeKey = scanKeyBytes("single-struct-merge", 1);
            db.put(0, mergeKey, 0, ColumnValue.ofBytes("base".getBytes(StandardCharsets.UTF_8)));
            db.merge(
                    0,
                    mergeKey,
                    0,
                    ColumnValue.ofBytes("-appended".getBytes(StandardCharsets.UTF_8)));
            Row mergeRow = db.get(0, mergeKey);
            assertNotNull(mergeRow);
            assertEquals("base-appended", new String(mergeRow.getBytes(0), StandardCharsets.UTF_8));

            // delete
            db.delete(0, scanKeyBytes("single-struct", 0), 0);
            assertNull(db.get(0, scanKeyBytes("single-struct", 0)));

            // scan
            assertNotNull(
                    db.get(0, scanKeyBytes("single-struct", 1)), "key must exist before scan");
            byte[] scanStart = scanKeyBytes("single-struct", 1);
            byte[] scanEnd = scanKeyBytes("single-struct", 10);
            try (io.cobble.structured.ScanCursor cursor = db.scan(0, scanStart, scanEnd)) {
                int scanned = 0;
                for (Row row : cursor) {
                    assertNotNull(row.getKey());
                    scanned++;
                }
                assertEquals(9, scanned);
            }

            // snapshot lifecycle
            GlobalSnapshot snap = db.snapshot();
            assertNotNull(snap);
            assertTrue(snap.id >= 0);

            List<GlobalSnapshot> snapshots = db.listSnapshots();
            assertFalse(snapshots.isEmpty());

            db.retainSnapshot(snap.id);
            db.expireSnapshot(snap.id);

            // nowSeconds / setTime
            int now = db.nowSeconds();
            assertTrue(now >= 0);
        }
    }

    @Test
    void scanCursorForEachLoop() throws IOException {
        Path dataDir = Files.createTempDirectory("cobble-java-scan-foreach-");
        Config config = new Config().addVolume(dataDir.toString()).numColumns(2).totalBuckets(1);
        try (Db db = Db.open(config)) {
            int count = 50;
            for (int i = 0; i < count; i++) {
                byte[] key = scanKeyBytes("foreach", i);
                db.put(0, key, 0, valueBytes("c0", i));
                db.put(0, key, 1, valueBytes("c1", i));
            }
            try (ScanCursor cursor =
                    db.scan(0, scanKeyBytes("foreach", 10), scanKeyBytes("foreach", 40))) {
                List<String> keys = new ArrayList<>();
                for (ScanCursor.Entry entry : cursor) {
                    keys.add(new String(entry.key, StandardCharsets.UTF_8));
                    assertNotNull(entry.columns);
                }
                assertEquals(30, keys.size());
                for (int i = 0; i < keys.size(); i++) {
                    String key = keys.get(i);
                    int idx = Integer.parseInt(key.substring(key.lastIndexOf('-') + 1));
                    assertEquals(10 + i, idx);
                }
            }
        }
    }

    @Test
    void distributedScanPlanSplitCursorRoundTrip() throws IOException {
        Path dataDir = Files.createTempDirectory("cobble-java-dist-scan-");
        Config config = new Config().addVolume(dataDir.toString()).numColumns(2).totalBuckets(1);
        try (Db db = Db.open(config)) {
            int count = 60;
            for (int i = 0; i < count; i++) {
                byte[] key = scanKeyBytes("dscan", i);
                db.put(0, key, 0, valueBytes("dscan-v0", i));
                db.put(0, key, 1, valueBytes("dscan-v1", i));
            }
            ShardSnapshot shardSnapshot = db.snapshot();
            assertTrue(db.retainSnapshot(shardSnapshot.snapshotId));

            GlobalSnapshot globalSnapshot;
            try (DbCoordinator coordinator = DbCoordinator.open(config)) {
                globalSnapshot =
                        coordinator.materializeGlobalSnapshot(
                                1,
                                shardSnapshot.snapshotId,
                                Collections.singletonList(shardSnapshot));
            }
            assertNotNull(globalSnapshot);

            ScanPlan plan =
                    ScanPlan.fromGlobalSnapshot(globalSnapshot)
                            .withStart(scanKeyBytes("dscan", 10))
                            .withEnd(scanKeyBytes("dscan", 30));
            List<ScanSplit> splits = plan.splits();
            assertEquals(1, splits.size());

            ScanSplit split = ScanSplit.fromJson(splits.get(0).toJson());
            try (ScanOptions options = new ScanOptions().columns(1);
                    ScanCursor cursor = split.openScannerWithOptions(config, options)) {
                List<ScanCursor.Entry> entries = new ArrayList<ScanCursor.Entry>();
                for (ScanCursor.Entry entry : cursor) {
                    entries.add(entry);
                }
                assertEquals(20, entries.size());
                for (int i = 0; i < entries.size(); i++) {
                    int expected = 10 + i;
                    ScanCursor.Entry entry = entries.get(i);
                    assertEquals(0, entry.bucket);
                    assertArrayEquals(scanKeyBytes("dscan", expected), entry.key);
                    assertEquals(1, entry.columns.length);
                    assertArrayEquals(valueBytes("dscan-v1", expected), entry.columns[0]);
                }
            }
        }
    }

    @Test
    void structuredScanCursorForEachLoop() throws IOException {
        Path dataDir = Files.createTempDirectory("cobble-java-structured-foreach-");
        Config config = new Config().addVolume(dataDir.toString()).numColumns(2).totalBuckets(1);
        try (io.cobble.structured.Db db = io.cobble.structured.Db.open(config)) {
            int count = 50;
            for (int i = 0; i < count; i++) {
                byte[] key = scanKeyBytes("sfore", i);
                db.put(0, key, 0, valueBytes("sc0", i));
                db.put(0, key, 1, valueBytes("sc1", i));
            }
            try (io.cobble.structured.ScanCursor cursor =
                    db.scan(0, scanKeyBytes("sfore", 5), scanKeyBytes("sfore", 25))) {
                List<Row> rows = new ArrayList<>();
                for (Row row : cursor) {
                    rows.add(row);
                    assertNotNull(row.getKey());
                }
                assertEquals(20, rows.size());
                for (int i = 0; i < rows.size(); i++) {
                    Row row = rows.get(i);
                    String key = new String(row.getKey(), StandardCharsets.UTF_8);
                    int idx = Integer.parseInt(key.substring(key.lastIndexOf('-') + 1));
                    assertEquals(5 + i, idx);
                    assertNotNull(row.getColumnValue(0));
                    assertTrue(row.getColumnValue(0).isBytes());
                }
            }
        }
    }

    @Test
    void scanPlanPreservesShardRanges() {
        ShardSnapshot shardSnapshot = new ShardSnapshot();
        shardSnapshot.dbId = "db-1";
        shardSnapshot.snapshotId = 17L;
        shardSnapshot.manifestPath = "file:///tmp/manifest";
        ShardSnapshot.Range first = new ShardSnapshot.Range();
        first.start = 2;
        first.end = 3;
        ShardSnapshot.Range second = new ShardSnapshot.Range();
        second.start = 6;
        second.end = 6;
        shardSnapshot.ranges = Arrays.asList(first, second);

        GlobalSnapshot snapshot = new GlobalSnapshot();
        snapshot.shardSnapshots = Collections.singletonList(shardSnapshot);

        List<ScanSplit> splits =
                ScanPlan.fromGlobalSnapshot(snapshot)
                        .withStart(new byte[] {1})
                        .withEnd(new byte[] {9})
                        .splits();

        assertEquals(1, splits.size());
        assertArrayEquals(new byte[] {1}, splits.get(0).start);
        assertArrayEquals(new byte[] {9}, splits.get(0).end);
        assertEquals(2, splits.get(0).shard.ranges.get(0).start);
        assertEquals(3, splits.get(0).shard.ranges.get(0).end);
        assertEquals(6, splits.get(0).shard.ranges.get(1).start);
        assertEquals(6, splits.get(0).shard.ranges.get(1).end);
        assertEquals("file:///tmp/manifest", splits.get(0).shard.manifestPath);
    }

    @Test
    void scanSplitConstructorPreservesBoundsAndPartitionMetadata() {
        ShardSnapshot shardSnapshot = new ShardSnapshot();
        shardSnapshot.dbId = "db-1";
        shardSnapshot.snapshotId = 17L;
        ShardSnapshot.Range range = new ShardSnapshot.Range();
        range.start = 2;
        range.end = 4;
        shardSnapshot.ranges = Collections.singletonList(range);

        ScanSplit split = new ScanSplit(shardSnapshot, new byte[] {1}, new byte[] {9});
        ScanSplit rebound = new ScanSplit(shardSnapshot, new byte[] {2, 3}, new byte[] {7});
        ScanSplit.Partition partition = rebound.splitAfter(3, new byte[] {5, 6});

        assertSame(shardSnapshot, split.shard);
        assertArrayEquals(new byte[] {1}, split.start);
        assertArrayEquals(new byte[] {9}, split.end);
        assertNull(split.startBucket);
        assertNull(split.startKeyExclusive);
        assertNull(split.endBucket);
        assertNull(split.endKeyInclusive);
        assertSame(shardSnapshot, rebound.shard);
        assertArrayEquals(new byte[] {2, 3}, rebound.start);
        assertArrayEquals(new byte[] {7}, rebound.end);
        assertNull(rebound.startBucket);
        assertNull(rebound.startKeyExclusive);
        assertNull(rebound.endBucket);
        assertNull(rebound.endKeyInclusive);
        assertSame(shardSnapshot, partition.before.shard);
        assertArrayEquals(new byte[] {2, 3}, partition.before.start);
        assertArrayEquals(new byte[] {7}, partition.before.end);
        assertNull(partition.before.startBucket);
        assertNull(partition.before.startKeyExclusive);
        assertEquals(Integer.valueOf(3), partition.before.endBucket);
        assertArrayEquals(new byte[] {5, 6}, partition.before.endKeyInclusive);
        assertSame(shardSnapshot, partition.after.shard);
        assertArrayEquals(new byte[] {2, 3}, partition.after.start);
        assertArrayEquals(new byte[] {7}, partition.after.end);
        assertEquals(Integer.valueOf(3), partition.after.startBucket);
        assertArrayEquals(new byte[] {5, 6}, partition.after.startKeyExclusive);
        assertNull(partition.after.endBucket);
        assertNull(partition.after.endKeyInclusive);
    }

    @Test
    void scanSplitJsonRoundTripsUnsignedBoundaryBytes() {
        ShardSnapshot shardSnapshot = new ShardSnapshot();
        shardSnapshot.dbId = "db-1";
        shardSnapshot.snapshotId = 17L;
        ShardSnapshot.Range range = new ShardSnapshot.Range();
        range.start = 2;
        range.end = 4;
        shardSnapshot.ranges = Collections.singletonList(range);

        ScanSplit split =
                new ScanSplit(
                        shardSnapshot,
                        new byte[] {(byte) 0xFC, 0x01},
                        new byte[] {(byte) 0xFE, 0x02},
                        Integer.valueOf(3),
                        new byte[] {(byte) 0xFF, 0x05},
                        Integer.valueOf(4),
                        new byte[] {(byte) 0xF8, 0x07});

        ScanSplit rebound = ScanSplit.fromJson(split.toJson());

        assertArrayEquals(new byte[] {(byte) 0xFC, 0x01}, rebound.start);
        assertArrayEquals(new byte[] {(byte) 0xFE, 0x02}, rebound.end);
        assertEquals(Integer.valueOf(3), rebound.startBucket);
        assertArrayEquals(new byte[] {(byte) 0xFF, 0x05}, rebound.startKeyExclusive);
        assertEquals(Integer.valueOf(4), rebound.endBucket);
        assertArrayEquals(new byte[] {(byte) 0xF8, 0x07}, rebound.endKeyInclusive);
    }

    private static ShardSnapshot tableShardSnapshot(
            String dbId, long snapshotId, int rangeStart, int rangeEnd) throws IOException {
        ShardSnapshot snapshot = new ShardSnapshot();
        snapshot.dbId = dbId;
        snapshot.snapshotId = snapshotId;
        snapshot.manifestPath = "file:///snapshots/" + dbId + "/" + snapshotId;
        ShardSnapshot.Range range = new ShardSnapshot.Range();
        range.start = rangeStart;
        range.end = rangeEnd;
        snapshot.ranges = Collections.singletonList(range);
        snapshot.timestampSeconds = snapshotId;
        snapshot.dataSizeBytes = 10L;
        snapshot.incrementalDataSizeBytes = 1L;
        String metadata =
                new String(
                        Files.readAllBytes(
                                Paths.get(
                                        "..",
                                        "..",
                                        "..",
                                        "spec",
                                        "table",
                                        "fixtures",
                                        "table_metadata_v1.json")),
                        StandardCharsets.UTF_8);
        metadata =
                metadata.substring(0, metadata.lastIndexOf('}'))
                        + ",\"_binding_precision_probe\":9007199254740993}";
        ShardSnapshot.SnapshotColumnFamily family = new ShardSnapshot.SnapshotColumnFamily();
        family.id = 0;
        family.numColumns = 3;
        family.options.metadata = metadata;
        snapshot.schemaId = snapshotId;
        snapshot.columnFamilies.put("default", family);
        return snapshot;
    }
}
