---
title: Java
parent: FFI Bindings
nav_order: 1
---

# Java Bindings

The `cobble-java` crate provides JNI bindings that expose Cobble's functionality to JVM-based applications. The Java API mirrors the Rust API closely, covering all major components: `SingleDb`, `Db`, `Reader`, structured wrappers, and distributed scan.

## Dependency

We have published the Java API to Maven Central. You can add it as a dependency in your `pom.xml`:

```xml
<dependency>
    <groupId>io.github.cobble-project</groupId>
    <artifactId>cobble</artifactId>
    <version>0.5.3</version>
</dependency>
```

## Java API Overview

### SingleDb

For single-machine embedded use. See [Single-Machine Embedded DB](../getting-started/single-db) for the full workflow.

```java
import io.cobble.GlobalSnapshot;
import io.cobble.SingleDb;

String configPath = "config.yaml";
SingleDb db = SingleDb.open(configPath);

// Write
db.put(0, "user:1".getBytes(), 0, "Alice".getBytes());

// Read
byte[] value = db.get(0, "user:1".getBytes(), 0);

// Snapshot and resume
GlobalSnapshot snapshot = db.snapshot();
db.close();
db = SingleDb.resume(configPath, snapshot.id);
```

### Db (Distributed)

For multi-shard deployments. See [Distributed Deployment](../getting-started/distributed) for the full workflow.

```java
import io.cobble.Db;
import io.cobble.Config;
import io.cobble.PendingSnapshot;
import io.cobble.RecoveryMode;
import io.cobble.ImportStorageMode;
import io.cobble.ShardSnapshot;

Db db = Db.open("config.yaml");
db.put(0, "key".getBytes(), 0, "value".getBytes());

// Create snapshot input for coordinator
ShardSnapshot input = db.snapshot();

// Restore into the same db identity
Db restored = Db.resumeFromSnapshot("config.yaml", input.snapshotId, db.id());

// Restore into a fresh db identity
Db restoredFresh = Db.openNewWithSnapshot("config.yaml", db.id(), input.snapshotId, null, null, ImportStorageMode.ADOPT_ASYNC);

// Restore from an explicit manifest path (always creates a fresh db identity)
Db restoredFromManifest = Db.openNewWithManifestPath("config.yaml", input.manifestPath, null, null, ImportStorageMode.ADOPT_ASYNC);

// Restore the latest snapshot and replay its durable WAL tail
Db recovered = Db.resumeFromSnapshot("config.yaml", input.snapshotId, db.id(), RecoveryMode.LATEST_WITH_WAL);

// Resume this db identity from an exact historical snapshot without replaying WAL
Db historical = Db.resumeFromSnapshot("config.yaml", input.snapshotId, db.id());

// Switch an active handle to an exact historical snapshot
db.switchToSnapshot(input.snapshotId);
```

The same `RecoveryMode` overloads are available on raw and structured `Db` and on `SingleDb`. See
[Write-Ahead Log](../architecture/wal) for the two recovery modes.

Raw and structured `Db` both expose `resumeFromSnapshot(...)` and `switchToSnapshot(...)`.
The active switch is runtime-only, must not overlap other calls on the same handle, and does not
create a snapshot. See [Active Snapshot Switch](../architecture/snapshot#active-snapshot-switch)
for its restart and WAL lifecycle limitations.

Load referenced files from `Readonly` volumes into primary storage with:

```java
long marked = db.loadReadonlyFilesToPrimary();
```

See [Loading Files from Readonly Volumes](../architecture/multi-volume#loading-files-from-readonly-volumes).

Raw and structured `Db` also expose `ImportStorageMode` and `waitForImportAdoption(...)` for
bucket rescaling. See [Rescale](../architecture/rescale).

Java uses `Config.MemtableType.ADAPTIVE` by default. `Db`, `SingleDb`, and their structured variants also expose `switchMemtableType(...)` for changing this choice at runtime. See [Memtable](../architecture/memtable#choosing-a-memtable-type).

Java `Config` exposes the same remote compaction failure policy as Rust:

```java
Config config =
        new Config()
                .addVolume("/data/cobble")
                .numColumns(1)
                .totalBuckets(128);

config.compactionRemoteAddr = "127.0.0.1:9000";
config.compactionRemoteTimeoutMs = 300_000L;
config.compactionRemoteFailureMode = Config.RemoteCompactionFailureMode.FALLBACK_LOCAL;

try (Db db = Db.open(config)) {
    // Transient remote compaction failures fall back to local compaction by default.
}
```

Use `Config.RemoteCompactionFailureMode.SKIP` when a writer should abandon a failed remote compaction attempt instead of doing local compaction. Permanent protocol, schema, and configuration errors are still surfaced to the DB.

### Reader

For snapshot-following reads. Reader visibility advances when new snapshots are materialized and reader refresh picks them up. See [Reader & Distributed Scan](../getting-started/reader-and-scan).

```java
import io.cobble.Reader;

Reader reader = Reader.openCurrent("config.yaml");
byte[] value = reader.get(0, "key".getBytes(), 0);
reader.refresh();
```

## Table APIs

Use `Table.create(db, name, schema)` or `Table.open(db, name)` for typed writes and reads over
an existing Db; `ReadOnlyTable.open(readOnlyDb, name)` opens a shard snapshot table.
Java cannot open tables whose schema contains `UInt32` or `UInt64`, even if those fields are not selected.

Write rows with `put(row)`; build keys with `keyBuilder()` for `get` and `multiGet`.
Use `projectByNames` to select fields and `scan` to iterate rows.
Pass `WriteOptions` to `put(row, options)` for per-write TTL or `awaitDurable(true)` when WAL is enabled.
Use `putDirect(row, keyBuffer, rowBuffer[, options])` to write with direct buffers.
`Table`, `TableReader`, and `ReadOnlyTable` support `getDirect(key, keyBuffer)`:

```java
try (DirectTableRow row = reader.getDirect(key, keyBuffer)) {
    if (row != null) consume(row.values());
}
```

Copy binary values if they must remain usable after the direct row is closed.

`table.snapshot()` waits for completion; `table.asyncSnapshot()` returns a
`CompletableFuture<ShardSnapshot>`. Use `startAsyncSnapshot()` when the snapshot ID is also needed
immediately, and `getShardSnapshot(id)` to retrieve metadata for a completed snapshot.
Keep the table and its database open until the future completes.

For catalog-managed tables, open `FileCatalog.open(config, storageId)`, then use `createTable`
or `loadTable`. Open writers and readers through the returned `CatalogTable`:

```java
runtimeConfig.totalBuckets(1);
try (CatalogTable table = catalog.loadTable(identifier);
        Table writer = table.writerBuilder(runtimeConfig).bucket(0).open();
        TableSnapshotCommitter committer = table.snapshotCommitter(runtimeConfig, 8)) {
    writer.put(row);
    committer.submit(1L, writer.snapshot()); // A global commit requires all shard reports.
    try (TableReader reader = table.readerBuilder(runtimeConfig).currentGlobalSnapshot().open()) {
        // Use reader.get(...), multiGet(...), or scan(...).
    }
}
```

Every writer requires `.bucket(id)` and owns exactly one bucket, with database identity
`bucket-<id>`. A worker assigned multiple buckets opens one writer per bucket.
Use `resumeFromSnapshot(committedShardSnapshotId)` for append; `open()` initializes or resumes
the retained empty snapshot 0, for a first write or overwrite. Snapshot and file IDs do not rewind.
META may use any configured filesystem. The caller must ensure that only one writer owns each
bucket at a time and disable automatic snapshot pruning. `materializeTable(db)` is a separate
lower-level API using an existing Db.

To read one fixed shard snapshot through the catalog:

```java
try (ReadOnlyTable reader = table.readonlyTableBuilder(runtimeConfig)
        .shardSnapshot(shardSnapshot.dbId, shardSnapshot.snapshotId).open()) {
    // Use reader.get(...), projectByNames(...), or scan(...).
}
```

The schema comes from the selected snapshot, not the latest catalog version. Close projections
and cursors before this reader; closing it also releases its internally opened database.

For distributed writes, build a `TableWritePlan` on the coordinator and send it to workers using
Java serialization:

```java
TableWritePlan plan = table.newWriteBuilder().totalBuckets(16).build();
// On a worker, after deserializing the plan:
try (Table writer = plan.writerBuilder(runtimeConfig)
        .bucket(0).open()) {
    writer.put(row);
}
```

Workers supply storage credentials and primary volumes through `runtimeConfig`.

Choose `currentGlobalSnapshot()` to follow new commits, or `globalSnapshot(id)` for a fixed reader.
Without a catalog, use `TableReader.openCurrent(config, name)` or `open(config, name, snapshotId)`.
Call `reader.refresh()` to explicitly check for a new commit in Latest mode.
Latest readers also check on read access at `config.reader.reloadToleranceSeconds` intervals;
`schema()` reports the loaded schema without checking storage. Fixed readers never advance.

Use `catalog.evolveSchema(identifier, changes)` with `TableSchemaChange` to add, rename, drop, or
widen fields. Apply the returned catalog version with `refreshWriter(writer)`; for local Db schema
changes, call `writer.refreshSchema()`. Rebuild projections after refreshing, and do not refresh
concurrently with writer operations. Custom transforms are not supported in Java.

For distributed scans, call `reader.scanPlan()` to capture the reader's selected fixed snapshot.
Use `plan.project(Arrays.asList("id", "name"))` for top-level fields, or
`plan.project(new TableReadSchema(selectedFields))` for nested selections. Build selections
from the existing schema, preserving field IDs and types; see
[Read selected fields](../getting-started/table#read-selected-fields).

```java
TableScanPlan plan = reader.scanPlan().project(new TableReadSchema(selectedFields));
for (TableScanSplit split : plan.splits()) {
    // Send each split to a worker using Java serialization.
}
// On a worker, after deserializing its split:
try (TableScanCursor scanner = split.openTypedScanner(config, readAheadBytes)) {
    List<Value> row;
    while ((row = scanner.nextRow()) != null) consume(row);
}
```

Each split carries its projection; workers do not need the original plan. Projection decoding
is prepared once and reused, not rebuilt per row. Use
`openScanner(config, fieldNames, readAheadBytes)` when encoded rows are preferred.

Close tables, readers, projections, direct rows, and scanners when finished. Retain referenced
snapshots while they are in use. Reader projections and scans keep their captured view across
refreshes and can outlive the reader. Closing a table does not close a caller-supplied Db;
close its projections and scans before explicitly closing that Db. Do not race table close or
writer schema refresh with other operations. See [Table](../getting-started/table) for configuration
and semantics.

## Process-Level Filesystem Fallback APIs

Java bindings expose process-level filesystem extension APIs so host frameworks can plug in their
own filesystem stack for Cobble volume access.

### Key Interfaces

- `ProcessFileSystems`: process-scoped register/clear entrypoints.
- `CustomFileSystemRegistry`: resolves `ProcessFileSystemRequest` into a `CustomFileSystem`.
- `CustomFileSystem`: filesystem operations used by Cobble native runtime.
- `CustomRandomAccessFile` / `CustomSequentialWriteFile`: file handles for read/write operations.

`CustomFileSystem.fileSize(path)` should return regular-file size metadata without opening a read
handle, or `null` when the path is not a regular file.

### Direct I/O Capability Contract

- `supportDirect()` declares whether the file handle supports direct `ByteBuffer` paths.
- If `supportDirect()` is `false`, JNI uses `byte[]` methods only.
- If `supportDirect()` is `true`, JNI may call `readAtDirect(...)` / `writeDirect(...)`.

### Minimal Registration Example

```java
ProcessFileSystems.registerCustomRegistry(
        request -> {
            String baseDir =
                    request.normalizedBaseDir() != null
                            ? request.normalizedBaseDir()
                            : request.baseDir();
            if (baseDir == null || baseDir.isBlank()) {
                return null;
            }
            return new MyCustomFileSystem(baseDir);
        });
```

Clear the process fallback registry when your process no longer needs it:

```java
ProcessFileSystems.clearCustomRegistry();
```

## Write APIs

Column family can be passed either by `String columnFamily` overloads or via options objects
(`io.cobble.*Options` / `io.cobble.structured.*Options`).

### 1) `byte[]` style (simple)

```java
Db db = Db.open("config.yaml");
db.put(0, "user:1".getBytes(), 0, "Alice".getBytes());
```

### 2) Direct buffer style (low JNI overhead)

```java
ByteBuffer key = ByteBuffer.allocateDirect(64);
ByteBuffer value = ByteBuffer.allocateDirect(256);
// write key/value bytes...
db.putDirectWithOptions(0, key, keyLen, 0, value, valueLen, null);
```

### 3) Structured style (typed columns)

```java
io.cobble.structured.Db sdb = io.cobble.structured.Db.open("config.yaml");
sdb.put(0, "user:1".getBytes(), 0, io.cobble.structured.ColumnValue.ofBytes("Alice".getBytes()));
```

### 4) Structured list-direct style (best for list writes)

```java
DirectListValueBuilder b = new DirectListValueBuilder(256);
b.append("a".getBytes());
b.append("b".getBytes());
sdb.mergeEncodedListDirectWithOptions(0, keyBuf, keyLen, 0, b.buffer(), b.length(), null);
```

### 5) Direct batches

Both `Db` and `structured.Db` accept reusable batches for one bucket and column.
Use the matching package's `DirectWriteBatch` for byte-column puts or merges.
The method you call determines how the key/value pairs are applied.

```java
DirectWriteBatch batch = new DirectWriteBatch(4096);
batch.put(key, keyLen, value, valueLen);
batch.put(otherKey, otherKeyLen, otherValue, otherValueLen);
db.mergeDirectBatchWithOptions(0, 0, batch, null);
batch.clear();
```

Use `putDirectBatchWithOptions` to overwrite, or `deleteDirectBatchWithOptions` with
`io.cobble.DirectDeleteBatch` to delete. Batches preserve input order but are not
transactions. An error can leave earlier entries applied; do not blindly retry merges.

For serializers, `streamingWriteBatch` and `streamingMergeBatch` expose a
`DataOutputStream`. Write a key, call `finishKey()`, write its value, then call
`finishElement()`. Entries may span buffers. Closing flushes completed entries.

## Read APIs

### 1) `byte[]` style (simple)

```java
byte[] value = db.get(0, "user:1".getBytes(), 0);
```

### 2) Direct view style (`DirectColumns` / `DirectRow`)

```java
try (DirectColumns cols = db.getDirectColumnsWithOptions(0, "user:1".getBytes(), ReadOptions.forColumns(0))) {
    ByteBuffer v = cols.get(0);
}
```

```java
try (io.cobble.structured.DirectRow row =
        sdb.getDirectWithOptions(0, "user:1".getBytes(), io.cobble.structured.ReadOptions.forColumns(0))) {
    ByteBuffer v = row.getBytes(0);
}
```

### 3) Encoded direct style (`DirectEncodedRow`) — recommended hot path

```java
try (DirectEncodedRow row = db.getDirectEncodedRowWithOptions(0, "user:1".getBytes(), ReadOptions.forColumns(0))) {
    byte[] v = row.decodeColumn(0, in -> decodeBytes(in));
}
```

```java
try (io.cobble.structured.DirectEncodedRow row =
        sdb.getDirectEncodedRowWithOptions(0, keyBuf, keyLen, io.cobble.structured.ReadOptions.forColumns(0))) {
    List<MyType> list = row.decodeListColumn(0, in -> decodeMyType(in));
}
```

For batched lookups of one bytes column, use `db.streamingMultiGet(options, bufferSize)`.
Write each key to `keyOutput()`, call `finishKey(bucket)`, then call `execute()`.
Results follow request order. `nextValue()` returns a bounded stream or `null`
for missing data. Close the result before reusing the batch.

### 4) Scan (local + distributed)

```java
try (ScanCursor cursor = db.scanWithOptions(0, start, end, ScanOptions.forColumns(0))) {
    for (ScanCursor.Entry entry = cursor.nextEntry();
            entry != null;
            entry = cursor.nextEntry()) {
        consume(entry.bucket, entry.key, entry.columns[0]);
    }
}
```

```java
try (DirectScanCursor cursor = db.scanDirectWithOptions(0, startBuf, startLen, endBuf, endLen, null)) {
    for (DirectScanEntry e : cursor) {
        int bucket = e.getBucket();
        ByteBuffer k = e.getKey();
    }
}
```

```java
try (io.cobble.structured.ScanCursor cursor =
        sdb.scanWithOptions(0, start, end, io.cobble.structured.ScanOptions.forColumns(0))) {
    for (io.cobble.structured.Row row = cursor.nextRow();
            row != null;
            row = cursor.nextRow()) {
        consume(row.getBucket(), row.getKey(), row.getBytes(0));
    }
}
```

```java
try (io.cobble.structured.DirectScanCursor cursor =
        sdb.scanDirectWithOptions(0, startBuf, startLen, endBuf, endLen, null)) {
    for (io.cobble.structured.DirectScanRow row = cursor.nextRow();
            row != null;
            row = cursor.nextRow()) {
        consume(row.getBucket(), row.getKey(), row.decodeBytesColumn(0, MyCodec::decode));
    }
}
```

Both direct cursors support `nextBatch(maxRows)`. An empty batch ends the scan.
Consume the returned views before advancing or closing the cursor.

```java
try (DirectScanCursor cursor = db.scanDirectWithOptions(0, null, 0, null, 0, null)) {
    for (DirectScanBatch batch = cursor.nextBatch(128); !batch.isEmpty();
            batch = cursor.nextBatch(128)) {
        for (DirectScanEntry entry : batch) {
            consume(entry.getBucket(), entry.getKey(), entry.columnsView().get(0));
        }
    }
}
```

The Java scan methods can accept open bounds:

- `byte[]` scan APIs (`Db` / `ReadOnlyDb` / structured `Db`) treat `null` `start` or `end` as an
  unbounded side.
- direct scan APIs treat `null` `ByteBuffer` plus length `0` as an unbounded side; JNI forwards
  that missing bound as native address `-1`.

Structured `DirectScanRow` exposes both the split bucket and the key as direct metadata; column
values are decoded on demand from the encoded row payload.

```java
ScanPlan plan = ScanPlan.fromGlobalSnapshot(manifest);
for (ScanSplit split : plan.splits()) {
    try (ScanCursor c = split.openScannerWithOptions("config.yaml", ScanOptions.forColumns(0))) {
        for (ScanCursor.Entry entry : c) {
            consume(entry.bucket, entry.key, entry.columns[0]);
        }
    }
}
```

Structured distributed scan behaves the same way: `StructuredScanSplit` is serializable, preserves
optional boundary metadata, and `splitAfter(bucket, keyInclusive)` returns `before` / `after`
halves around that row boundary.

## Structured Priority Queue APIs

Structured `Db` and `SingleDb` expose column-family-scoped priority queues through
`io.cobble.structured.PriorityQueue`.

```java
io.cobble.structured.Db db = io.cobble.structured.Db.open("config.yaml");

// Create a new queue, open an existing one, or open/create on first use.
PriorityQueue queue = db.getOrNewPriorityQueue("timers");
```

Each queue owns one dedicated structured column family with one bytes column. Items are ordered by
key within each bucket. Queue consumption is cursor based: advancing or polling moves a monotonic
cursor, making the consumed key and all earlier keys invisible. Offering an item at or before the
current cursor does not make it visible again.

`PriorityQueue` is an `AutoCloseable` native object. The parent `Db` or `SingleDb` only creates the
queue handle; after construction, queue operations go directly through the queue native handle,
which caches the resolved column-family metadata used by cursor operations. Close queue handles
before closing the parent DB handle.

### Heap-buffer APIs

```java
queue.offer(0, "timer:001".getBytes(), payload);
queue.offer(0, "timer:002".getBytes(), payload);

PriorityQueue.Entry next = queue.peek(0);       // does not advance
PriorityQueue.Entry consumed = queue.poll(0);   // advances to consumed key

List<PriorityQueue.Entry> fixed = queue.peekBatch(0, 128);
List<PriorityQueue.Entry> dynamic = queue.pollBatch(0);

queue.advance(0, "timer:010".getBytes());
byte[] cursor = queue.cursor(0);
queue.delete(0, "timer:020".getBytes());
```

- `newPriorityQueue(name)` creates a new queue and fails if it already exists.
- `getPriorityQueue(name)` opens an existing queue and validates that it is a queue column family.
- `getOrNewPriorityQueue(name)` opens an existing queue or creates it on first use.
- `peek(...)` / `peekBatch(...)` read without moving the cursor.
- `poll(...)` / `pollBatch(...)` return visible entries and advance once to the last consumed key.
- Passing an explicit `batchSize` bounds the returned count; passing `0` returns an empty batch.
- The no-`batchSize` batch overload returns one physical-boundary-sized batch, stopping after the
  next SST block, Parquet row group, or file boundary when the source has such a boundary.

### Direct-buffer APIs

Use direct APIs on timer or queue hot paths to avoid JNI heap-array materialization.

```java
ByteBuffer key = ByteBuffer.allocateDirect(64);
ByteBuffer value = ByteBuffer.allocateDirect(256);
// write key/value bytes into [0, keyLen) and [0, valueLen)

queue.offerDirect(0, key, keyLen, value, valueLen);

try (DirectPriorityQueueEntry entry = queue.peekDirect(0)) {
    if (entry != null) {
        ByteBuffer keyView = entry.getKey();
        ByteBuffer valueView = entry.getValue();
    }
}

try (DirectPriorityQueueBatch batch = queue.peekBatchDirect(0)) {
    for (DirectPriorityQueueEntry entry : batch) {
        ByteBuffer keyView = entry.getKey();
        ByteBuffer valueView = entry.getValue();
    }
}

queue.advance(0, key, keyLen);
```

Direct single-entry results own their payload and must be closed. Entries obtained from
`DirectPriorityQueueBatch` are borrowed views and stay valid only until the parent batch is closed.
There is no separate `advanceDirect` method; direct cursor advancement is exposed as the
`advance(int bucket, ByteBuffer keyBuffer, int keyLength)` overload.

## Performance Guidance

For hot paths, prefer direct buffer APIs.

| Style | Typical cost | Recommendation |
|---|---|---|
| `byte[]` | Most JNI copy/allocation | Good for simplicity |
| Direct view (`DirectColumns`/`DirectRow`) | Lower copy, lower allocation | Good default for performance |
| `DirectEncodedRow` | Lowest decode overhead, best control | **Best performance path** |

## Snapshot Lifecycle APIs

Distributed `Db` also exposes asynchronous snapshot lifecycle control for checkpoint-style integrations:

```java
PendingSnapshot<ShardSnapshot> pending = db.startAsyncSnapshot();
long snapshotId = pending.snapshotId();

// Cancel while the snapshot is still in flight.
boolean cancelled = db.cancelSnapshot(snapshotId);

// Or wait for the materialized shard snapshot payload.
ShardSnapshot snapshot = pending.future().get();

// Later, retain/expire the completed snapshot explicitly if needed.
db.retainSnapshot(snapshot.snapshotId);
db.expireSnapshot(snapshot.snapshotId);

// Out-of-band prune tool (no Db instance required):
SnapshotTools.pruneShardSnapshot(config, snapshot.dbId, snapshot.snapshotId);
```

- `asyncSnapshot()` returns only the `CompletableFuture<ShardSnapshot>`.
- `startAsyncSnapshot()` returns both the snapshot id and the future via `PendingSnapshot`.
- `cancelSnapshot(snapshotId)` only succeeds before manifest publication completes.
- After the snapshot future completes, use `ShardSnapshot.manifestPath` with
  `SnapshotTools.loadShardSnapshot(config, dbId, path)` to read captured metadata without opening a writer DB.
- `SnapshotTools.pruneShardSnapshot(config, dbId, snapshotId)` supports external shard lifecycle managers;
  use the [cleanup tools](#snapshot-cleanup) for offline shard/global removal with explicit options.
- The same snapshot lifecycle APIs are also available on `io.cobble.structured.Db`.

## Standalone Snapshots and Exports

Raw and structured `Db` provide `snapshotTo(destination)` for current state and
`exportSnapshot(id, destination)` for a completed snapshot. For a global export:

```java
Config.VolumeDescriptor destination =
        Config.VolumeDescriptor.singleVolume("file:///backups/run-001");
Config.VolumeDescriptor shardDestination =
        Config.VolumeDescriptor.singleVolume("file:///backups/run-001/shards");
List<ShardSnapshot> reports = new ArrayList<>();
for (Db shard : shards) {
    try (ExportSnapshotHandle handle = shard.snapshotTo(shardDestination)) {
        reports.add(handle.future().get());
    }
}
GlobalSnapshot snapshot = coordinator.takeExportedGlobalSnapshot(totalBuckets, reports);
coordinator.materializeExportedGlobalSnapshot(snapshot, destination);
```

Use a fresh destination outside online storage, with all shards under `shards/`.
See [Standalone Snapshots and Exports](../architecture/snapshot#standalone-snapshots-and-exports).

## Snapshot Cleanup

After stopping all readers, writers, compactors, and snapshot publication:

```java
SnapshotCleanupOptions options = new SnapshotCleanupOptions();
options.includeOlderSnapshots = true;
SnapshotCleanupResult result = SnapshotTools.cleanupGlobalSnapshot(
        metadataVolume, Collections.emptyList(), snapshotId, options);
```

For one shard, use `SnapshotTools.cleanupShardSnapshot(metadataVolume, otherVolumes,
dbId, snapshotId, options)`. Volumes use `Config.VolumeDescriptor`, including any
required credentials. Omitting `options` selects only the requested snapshot;
dependencies and export leases are always protected. Results include deletion counts
and `preservedSnapshots`, with `reasons` and a null `dbId` for retained globals.
See [Snapshot Cleanup](../reference/tools#snapshot-cleanup) for directory layout,
options, and dependency safety.

## Memory Management

Java objects hold opaque pointers to Rust `Arc<T>` allocations. Calling `close()` on a Java wrapper releases the underlying Rust resources. If `close()` is not called, resources will not be freed and **may lead to memory leaks**. It is recommended to use try-with-resources or ensure `close()` is called in a `finally` block.

## Bundled CLI

The Java artifact also bundles the `cobble-cli` executable for the packaged
platform. This is useful when a JVM application wants to start operational
tools such as the remote compactor or web monitor without installing a separate
Rust binary.

You can run the bundled CLI directly from the jar:

```bash
java -jar cobble-0.5.3.jar --help
java -jar cobble-0.5.3.jar remote-compactor --config ./config.yaml --bind 127.0.0.1:18888
java -jar cobble-0.5.3.jar web-monitor --config ./config.yaml --bind 127.0.0.1:8080
```

Arguments after `java -jar ...` are forwarded to `cobble-cli` unchanged. The
child process inherits stdout and stderr, so logs are visible in the same
terminal. Long-running commands stop when the Java process is terminated.

JVM applications can also start the bundled CLI through `io.cobble.CobbleCli`:

```java
import io.cobble.CobbleCli;
import io.cobble.CobbleCliProcess;
import java.nio.file.Paths;

try (CobbleCliProcess process =
        CobbleCli.startRemoteCompactor(Paths.get("config.yaml"), "127.0.0.1:18888")) {
    // Keep the process for as long as the remote compactor should run.
    process.waitFor();
}
```

The same wrapper can run the shared-storage dedicated compactor for local paths or storage URLs:

```java
import java.util.Arrays;

try (CobbleCliProcess process =
        CobbleCli.startDedicatedCompactor(
                Paths.get("config.yaml"),
                Arrays.asList("s3://state-bucket/cobble"),
                4,
                1000L)) {
    process.waitFor();
}
```

Schedulers can keep discovery and execution independent. The monitor produces portable plans and
the executor revalidates each plan immediately before compaction:

```java
try (DedicatedCompactionMonitor monitor =
                DedicatedCompactionMonitor.scan(
                        Paths.get("config.yaml"), "s3://state-bucket/cobble");
        DedicatedCompactionExecutor executor =
                DedicatedCompactionExecutor.open(Paths.get("config.yaml"))) {
    for (DedicatedCompactionPlan plan : monitor.poll()) {
        executor.execute(plan);
    }
}
```

Use `watchDatabases` instead of `scan` when the scheduler already has an exact list of DB
directories. A serialized `DedicatedCompactionPlan` can be placed on an external queue; it does not
contain storage credentials. Its volume locations are absolute, while credentials and storage
options are applied from the executor config.

For custom redirection or environment variables, build a `ProcessBuilder` first:

```java
import io.cobble.CobbleCli;
import io.cobble.CobbleCliProcess;
import io.cobble.NativeProfile;
import java.io.File;
import java.util.Arrays;

ProcessBuilder builder =
        CobbleCli.command(
                NativeProfile.RELEASE,
                Arrays.asList("web-monitor", "--config", "config.yaml", "--bind", "127.0.0.1:8080"));
builder.redirectOutput(new File("cobble-web-monitor.out"));
builder.redirectError(new File("cobble-web-monitor.err"));

try (CobbleCliProcess process = CobbleCli.start(builder)) {
    process.waitFor();
}
```

By default, the wrapper extracts the bundled release executable from the jar.
Use `-Dcobble.native.profile=debug` or `COBBLE_NATIVE_PROFILE=debug` to select
the debug executable when it is packaged. To use an external binary instead,
set `-Dcobble.cli.path=/path/to/cobble-cli` or `COBBLE_CLI_PATH`.

## Building

If you want to customize your java APIs, you can compile by yourself. The Java binding consists of two parts:

1. **Native library** (Rust → shared library via `cdylib`)
2. **Java API** (Maven project with JNI wrappers)

`cobble-java` re-exposes `storage-*` features and forwards them through the internal `cobble-binding` crate.
For the full feature list and usage examples, refer to `cobble`:
https://crates.io/crates/cobble

Java native build commands use `--features storage-all` on `cobble-java`, so Java artifacts include all Cobble optional OpenDAL backend features (`cos`, `oss`, `s3`, `ftp`, `goosefs`, `hdfs`, `sftp`).

```bash
# Local debug build (current platform only, includes debug + release JNI libs and CLI binaries)
cd cobble-binding/cobble-java/java
./mvnw package
```

Local `mvn package` only bundles the current host platform into the jar (for fast debugging).

To produce a **single multi-platform jar** (including `debug` + `release` JNI libs and CLI binaries for common platforms), use the manual GitHub Actions workflow:

- Workflow: `.github/workflows/java-multi-platform-jar.yml`
- Trigger: **Actions -> Build Java Multi-platform JAR -> Run workflow**
- Branch: choose the branch with GitHub Actions' **Use workflow from** selector
- Output: downloadable jar artifact from the workflow run

Manual runs require the selected branch to use a `-SNAPSHOT` Maven version and publish that
multi-platform snapshot package to Maven Central. Pushes and successful Java CI runs do not publish
snapshot packages automatically.

The platforms included in the multi-platform jar are:

- `macos-aarch64`
- `macos-x86_64`
- `linux-x86_64`
- `linux-aarch64`
- `windows-x86_64`

For publishing, the same workflow also runs on **GitHub Release published** events and deploys the multi-platform build to **Maven Central** (via Sonatype `central-publishing-maven-plugin`).

Required repository secrets for release publishing:

- `MAVEN_CENTRAL_USERNAME` (Central Portal user token username)
- `MAVEN_CENTRAL_PASSWORD` (Central Portal user token password)
- `MAVEN_GPG_PRIVATE_KEY` (ASCII-armored private key, or base64-encoded armored key)
- `MAVEN_GPG_PASSPHRASE`
