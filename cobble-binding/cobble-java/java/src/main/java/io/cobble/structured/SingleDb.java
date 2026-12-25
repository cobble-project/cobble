package io.cobble.structured;

import io.cobble.Config;
import io.cobble.GlobalSnapshot;
import io.cobble.MemoryUsage;
import io.cobble.NativeLoader;
import io.cobble.NativeObject;

import java.util.List;
import java.util.Locale;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;

/**
 * A structured single-node database with typed column support (Bytes and List).
 *
 * <p>Wraps an underlying single-node Cobble DB and provides typed read/write interfaces that
 * automatically encode/decode column values according to the schema.
 *
 * <p>Unlike {@link Db}, this variant manages a single-node coordinator internally, producing {@link
 * GlobalSnapshot} on snapshot operations.
 *
 * <p>Example:
 *
 * <pre>{@code
 * SingleDb db = SingleDb.open(config);
 * db.updateSchema()
 *     .addListColumn(1, ListConfig.of(100, ListRetainMode.LAST))
 *     .commit();
 *
 * db.put(0, key, 0, ColumnValue.ofBytes(data));
 * db.merge(0, key, 1, ColumnValue.ofList(new byte[][] { elem1 }));
 *
 * Row row = db.get(0, key);
 * }</pre>
 */
public final class SingleDb extends NativeObject {
    private static volatile DirectBufferPool directBufferPool = DirectBufferPool.defaults();

    private SingleDb(long nativeHandle) {
        super(nativeHandle);
    }

    // ── open ──────────────────────────────────────────────────────────────────

    /** Open a structured single DB from a config file path. */
    public static SingleDb open(String configPath) {
        NativeLoader.load();
        long h = openHandle(configPath);
        if (h == 0L) {
            throw new IllegalStateException("failed to open structured single db");
        }
        return wrapOpenedSingleDb(h);
    }

    /** Open a structured single DB from Java {@link Config}. */
    public static SingleDb open(Config config) {
        if (config == null) {
            throw new IllegalArgumentException("config must not be null");
        }
        NativeLoader.load();
        long h = openHandleFromJson(config.toJson());
        if (h == 0L) {
            throw new IllegalStateException("failed to open structured single db from config json");
        }
        return wrapOpenedSingleDb(h);
    }

    private static synchronized boolean configureDirectBufferPool(
            int bufferSizeBytes, int maxPoolSize) {
        DirectBufferPool current = directBufferPool;
        if (bufferSizeBytes < current.bufferSizeBytes() || maxPoolSize < current.maxPoolSize()) {
            return false;
        }
        if (bufferSizeBytes == current.bufferSizeBytes() && maxPoolSize == current.maxPoolSize()) {
            return true;
        }
        directBufferPool = new DirectBufferPool(bufferSizeBytes, maxPoolSize);
        return true;
    }

    private static void initializeDirectBufferPool(long nativeHandle) {
        int[] resolved = directBufferPoolConfig(nativeHandle);
        if (resolved == null || resolved.length != 2) {
            throw new IllegalStateException(
                    "failed to load direct buffer pool config from structured single db");
        }
        if (!configureDirectBufferPool(resolved[0], resolved[1])) {
            throw new IllegalStateException(
                    "direct buffer pool config can only grow: requested "
                            + resolved[0]
                            + " / "
                            + resolved[1]
                            + ", current "
                            + directBufferPool.bufferSizeBytes()
                            + " / "
                            + directBufferPool.maxPoolSize());
        }
    }

    private static SingleDb wrapOpenedSingleDb(long nativeHandle) {
        SingleDb db = new SingleDb(nativeHandle);
        try {
            initializeDirectBufferPool(nativeHandle);
            return db;
        } catch (RuntimeException e) {
            try {
                db.close();
            } catch (RuntimeException closeError) {
                e.addSuppressed(closeError);
            }
            throw e;
        }
    }

    public Schema currentSchema() {
        return Schema.fromJson(currentSchemaJson(nativeHandle));
    }

    public StructuredSchemaBuilder updateSchema() {
        long h = createSchemaBuilder(nativeHandle);
        if (h == 0L) {
            throw new IllegalStateException("failed to create structured schema builder");
        }
        return new StructuredSchemaBuilder(h);
    }

    /**
     * Create one structured priority queue backed by its own dedicated column family.
     *
     * <p>The queue stores one bytes column and orders items by key within each bucket.
     */
    public PriorityQueue newPriorityQueue(String name) {
        return new PriorityQueue(this, newPriorityQueue(nativeHandle, name));
    }

    /** Open one existing structured priority queue by name. */
    public PriorityQueue getPriorityQueue(String name) {
        return new PriorityQueue(this, getPriorityQueue(nativeHandle, name));
    }

    /**
     * Open one existing priority queue or create it on first use.
     *
     * <p>If the column family already exists, it must already be marked as a priority queue.
     */
    public PriorityQueue getOrNewPriorityQueue(String name) {
        return new PriorityQueue(this, getOrNewPriorityQueue(nativeHandle, name));
    }

    // ── typed write operations ────────────────────────────────────────────────

    /** Put a typed column value for a key. */
    public void put(int bucket, byte[] key, int column, ColumnValue value) {
        if (value.isBytes()) {
            putBytes(nativeHandle, bucket, key, column, value.asBytes());
        } else {
            putList(nativeHandle, bucket, key, column, value.asList());
        }
    }

    /** Put a typed column value for a key in a specific column family. */
    public void put(int bucket, byte[] key, String columnFamily, int column, ColumnValue value) {
        try (WriteOptions options = WriteOptions.withColumnFamily(columnFamily)) {
            putWithOptions(bucket, key, column, value, options);
        }
    }

    /** Convenience: put a bytes value for a column. */
    public void put(int bucket, byte[] key, int column, byte[] value) {
        putBytes(nativeHandle, bucket, key, column, value);
    }

    /** Convenience: put a bytes value for a column in a specific column family. */
    public void put(int bucket, byte[] key, String columnFamily, int column, byte[] value) {
        try (WriteOptions options = WriteOptions.withColumnFamily(columnFamily)) {
            putWithOptions(bucket, key, column, ColumnValue.ofBytes(value), options);
        }
    }

    /** Put a typed column value with explicit write options. */
    public void putWithOptions(
            int bucket, byte[] key, int column, ColumnValue value, WriteOptions options) {
        long woh = options == null ? 0L : options.getNativeHandle();
        if (value.isBytes()) {
            putBytesWithOptions(nativeHandle, bucket, key, column, value.asBytes(), woh);
        } else {
            putListWithOptions(nativeHandle, bucket, key, column, value.asList(), woh);
        }
    }

    /** Merge a typed column value for a key. */
    public void merge(int bucket, byte[] key, int column, ColumnValue value) {
        if (value.isBytes()) {
            mergeBytes(nativeHandle, bucket, key, column, value.asBytes());
        } else {
            mergeList(nativeHandle, bucket, key, column, value.asList());
        }
    }

    /** Merge a typed column value for a key in a specific column family. */
    public void merge(int bucket, byte[] key, String columnFamily, int column, ColumnValue value) {
        try (WriteOptions options = WriteOptions.withColumnFamily(columnFamily)) {
            mergeWithOptions(bucket, key, column, value, options);
        }
    }

    /** Convenience: merge a bytes value for a column. */
    public void merge(int bucket, byte[] key, int column, byte[] value) {
        mergeBytes(nativeHandle, bucket, key, column, value);
    }

    /** Convenience: merge a bytes value for a column in a specific column family. */
    public void merge(int bucket, byte[] key, String columnFamily, int column, byte[] value) {
        try (WriteOptions options = WriteOptions.withColumnFamily(columnFamily)) {
            mergeWithOptions(bucket, key, column, ColumnValue.ofBytes(value), options);
        }
    }

    /** Merge a typed column value with explicit write options. */
    public void mergeWithOptions(
            int bucket, byte[] key, int column, ColumnValue value, WriteOptions options) {
        long woh = options == null ? 0L : options.getNativeHandle();
        if (value.isBytes()) {
            mergeBytesWithOptions(nativeHandle, bucket, key, column, value.asBytes(), woh);
        } else {
            mergeListWithOptions(nativeHandle, bucket, key, column, value.asList(), woh);
        }
    }

    /** Delete one column value for a key. */
    public void delete(int bucket, byte[] key, int column) {
        deleteWithOptions(bucket, key, column, null);
    }

    /** Delete one column value for a key in a specific column family. */
    public void delete(int bucket, byte[] key, String columnFamily, int column) {
        try (WriteOptions options = WriteOptions.withColumnFamily(columnFamily)) {
            deleteWithOptions(bucket, key, column, options);
        }
    }

    /** Delete one column value for a key with explicit write options. */
    public void deleteWithOptions(int bucket, byte[] key, int column, WriteOptions options) {
        long woh = options == null ? 0L : options.getNativeHandle();
        deleteWithOptions(nativeHandle, bucket, key, column, woh);
    }

    // ── typed read operations ─────────────────────────────────────────────────

    /**
     * Get all columns for a key as a typed {@link Row}.
     *
     * @return typed row, or null if key does not exist
     */
    public Row get(int bucket, byte[] key) {
        Object[] raw = getTyped(nativeHandle, bucket, key);
        return Row.fromRawColumns(key, raw);
    }

    /** Get all columns for a key from a specific column family. */
    public Row get(int bucket, byte[] key, String columnFamily) {
        try (ReadOptions options = new ReadOptions().clearColumns().columnFamily(columnFamily)) {
            return getWithOptions(bucket, key, options);
        }
    }

    /**
     * Get columns for a key with read options (supports projection).
     *
     * @return typed row, or null if key does not exist
     */
    public Row getWithOptions(int bucket, byte[] key, ReadOptions options) {
        long roh = options == null ? 0L : options.getNativeHandle();
        Object[] raw = getTypedWithOptions(nativeHandle, bucket, key, roh);
        return Row.fromRawColumns(key, raw);
    }

    /**
     * Read several keys in one batch from a consistent database-state snapshot.
     *
     * <p>{@code buckets} and {@code keys} must have the same length. The returned array has the
     * same length as the input; each element is {@code null} (key not found) or a {@link Row}.
     */
    public Row[] multiGet(int[] buckets, byte[][] keys) {
        Object[] raw = multiGetTyped(nativeHandle, buckets, keys, 0L);
        return rawToRows(buckets, keys, raw);
    }

    /** Batch multi-get with explicit native-backed read options. */
    public Row[] multiGetWithOptions(int[] buckets, byte[][] keys, ReadOptions options) {
        long roh = options == null ? 0L : options.getNativeHandle();
        Object[] raw = multiGetTyped(nativeHandle, buckets, keys, roh);
        return rawToRows(buckets, keys, raw);
    }

    private static Row[] rawToRows(int[] buckets, byte[][] keys, Object[] raw) {
        Row[] rows = new Row[raw.length];
        for (int i = 0; i < raw.length; i++) {
            if (raw[i] != null) {
                rows[i] = Row.fromRawColumns(keys[i], (Object[]) raw[i]);
            }
        }
        return rows;
    }

    /** Open a structured scan cursor within [startKeyInclusive, endKeyExclusive). */
    public ScanCursor scan(int bucket, byte[] startKeyInclusive, byte[] endKeyExclusive) {
        return scanWithOptions(bucket, startKeyInclusive, endKeyExclusive, null);
    }

    /** Open a structured scan cursor in a specific column family. */
    public ScanCursor scan(
            int bucket, byte[] startKeyInclusive, byte[] endKeyExclusive, String columnFamily) {
        try (ScanOptions options = new ScanOptions().columnFamily(columnFamily)) {
            return scanWithOptions(bucket, startKeyInclusive, endKeyExclusive, options);
        }
    }

    /** Open a structured scan cursor with explicit scan options. */
    public ScanCursor scanWithOptions(
            int bucket, byte[] startKeyInclusive, byte[] endKeyExclusive, ScanOptions options) {
        long soh = options == null ? 0L : options.getNativeHandle();
        long h =
                openStructuredScanCursor(
                        nativeHandle, bucket, startKeyInclusive, endKeyExclusive, soh);
        if (h == 0L) {
            throw new IllegalStateException("failed to open structured scan cursor");
        }
        return new ScanCursor(h);
    }

    // ── metadata / time ───────────────────────────────────────────────────────

    /** Return current time in seconds from the DB's time provider. */
    public int nowSeconds() {
        return nowSeconds(nativeHandle);
    }

    /** Set manual time provider seconds (only effective when config uses manual time). */
    public void setTime(int nextSeconds) {
        if (nextSeconds < 0) {
            throw new IllegalArgumentException("nextSeconds must be >= 0");
        }
        setTime(nativeHandle, nextSeconds);
    }

    /**
     * Switch the active memtable type used by future active memtables in this process.
     *
     * <p>This is a runtime-only setting: it does not modify the persisted {@link Config}. When
     * {@code flushCurrent} is {@code false}, the active memtable is left untouched and the target
     * type applies at its next natural rotation. When {@code flushCurrent} is {@code true}, a
     * non-empty active memtable is rotated through the normal manual-flush and auto-snapshot path
     * (the call returns once rotation is scheduled, not after the data reaches disk), while an
     * empty active table is immediately replaced when its implementation differs.
     *
     * @param memtableType target memtable type (hash, skiplist, vec, or adaptive; a concrete type
     *     pins the memtable and disables adaptive statistics, adaptive re-enables them)
     * @param flushCurrent whether to rotate the current memtable before switching
     */
    public void switchMemtableType(Config.MemtableType memtableType, boolean flushCurrent) {
        if (memtableType == null) {
            throw new IllegalArgumentException("memtableType must not be null");
        }
        switchMemtableType(
                nativeHandle, memtableType.name().toLowerCase(Locale.ROOT), flushCurrent);
    }

    /**
     * Adjust the entire DB's memory limits. Finish reads and writes and close scans and schema
     * builders first. Reducing the buffer count schedules a flush without waiting for disk I/O.
     */
    public void reconfigureMemory(long blockCacheSizeBytes, int memtableBufferCount) {
        reconfigureMemoryNative(nativeHandle, blockCacheSizeBytes, memtableBufferCount);
    }

    /** Returns current limits and accounted memory across this DB. */
    public MemoryUsage memoryUsage() {
        return memoryUsageNative(nativeHandle);
    }

    // ── snapshot lifecycle ────────────────────────────────────────────────────

    /** Trigger snapshot creation asynchronously and return a future of global snapshot. */
    public CompletableFuture<GlobalSnapshot> asyncSnapshot() {
        CompletableFuture<String> snapshotJsonFuture = new CompletableFuture<>();
        asyncSnapshot(nativeHandle, snapshotJsonFuture);
        return snapshotJsonFuture.thenApply(GlobalSnapshot::fromJson);
    }

    /** Trigger snapshot creation and block until global snapshot manifest is materialized. */
    public GlobalSnapshot snapshot() {
        try {
            return asyncSnapshot().get();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("snapshot interrupted", e);
        } catch (ExecutionException e) {
            Throwable cause = e.getCause() == null ? e : e.getCause();
            throw new IllegalStateException("snapshot failed: " + cause.getMessage(), cause);
        }
    }

    /** Retain one global snapshot. */
    public boolean retainSnapshot(long snapshotId) {
        return retainSnapshot(nativeHandle, snapshotId);
    }

    /** Expire one global snapshot. */
    public boolean expireSnapshot(long snapshotId) {
        return expireSnapshot(nativeHandle, snapshotId);
    }

    /**
     * Mark every currently referenced READONLY file for asynchronous loading into primary storage.
     *
     * @return number of READONLY files marked by this call
     */
    public long loadReadonlyFilesToPrimary() {
        return loadReadonlyFilesToPrimary(nativeHandle);
    }

    /** List global snapshots materialized by this single-node coordinator. */
    public List<GlobalSnapshot> listSnapshots() {
        return GlobalSnapshot.listFromJson(listSnapshotsJson(nativeHandle));
    }

    // ── native methods ────────────────────────────────────────────────────────

    @Override
    protected native void disposeInternal(long nativeHandle);

    private static native long openHandle(String configPath);

    private static native int[] directBufferPoolConfig(long nativeHandle);

    private static native long openHandleFromJson(String configJson);

    private static native String currentSchemaJson(long nativeHandle);

    private static native long createSchemaBuilder(long nativeHandle);

    private static native long newPriorityQueue(long nativeHandle, String name);

    private static native long getPriorityQueue(long nativeHandle, String name);

    private static native long getOrNewPriorityQueue(long nativeHandle, String name);

    // bytes put/merge
    private static native void putBytes(
            long nativeHandle, int bucket, byte[] key, int column, byte[] value);

    private static native void putBytesWithOptions(
            long nativeHandle,
            int bucket,
            byte[] key,
            int column,
            byte[] value,
            long writeOptionsHandle);

    private static native void mergeBytes(
            long nativeHandle, int bucket, byte[] key, int column, byte[] value);

    private static native void mergeBytesWithOptions(
            long nativeHandle,
            int bucket,
            byte[] key,
            int column,
            byte[] value,
            long writeOptionsHandle);

    // list put/merge
    private static native void putList(
            long nativeHandle, int bucket, byte[] key, int column, byte[][] elements);

    private static native void putListWithOptions(
            long nativeHandle,
            int bucket,
            byte[] key,
            int column,
            byte[][] elements,
            long writeOptionsHandle);

    private static native void mergeList(
            long nativeHandle, int bucket, byte[] key, int column, byte[][] elements);

    private static native void mergeListWithOptions(
            long nativeHandle,
            int bucket,
            byte[] key,
            int column,
            byte[][] elements,
            long writeOptionsHandle);

    private static native void deleteWithOptions(
            long nativeHandle, int bucket, byte[] key, int column, long writeOptionsHandle);

    // typed get
    private static native Object[] getTyped(long nativeHandle, int bucket, byte[] key);

    private static native Object[] getTypedWithOptions(
            long nativeHandle, int bucket, byte[] key, long readOptionsHandle);

    private static native Object[] multiGetTyped(
            long nativeHandle, int[] buckets, byte[][] keys, long readOptionsHandle);

    // typed scan
    private static native long openStructuredScanCursor(
            long nativeHandle,
            int bucket,
            byte[] startKeyInclusive,
            byte[] endKeyExclusive,
            long scanOptionsHandle);

    private static native int nowSeconds(long nativeHandle);

    private static native void setTime(long nativeHandle, int nextSeconds);

    private static native void switchMemtableType(
            long nativeHandle, String memtableType, boolean flushCurrent);

    private static native void reconfigureMemoryNative(
            long handle, long blockCacheSizeBytes, int memtableBufferCount);

    private static native MemoryUsage memoryUsageNative(long handle);

    private static native void asyncSnapshot(
            long nativeHandle, CompletableFuture<String> snapshotJsonFuture);

    private static native boolean retainSnapshot(long nativeHandle, long snapshotId);

    private static native boolean expireSnapshot(long nativeHandle, long snapshotId);

    private static native long loadReadonlyFilesToPrimary(long nativeHandle);

    private static native String listSnapshotsJson(long nativeHandle);
}
