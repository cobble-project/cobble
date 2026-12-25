package io.cobble.structured;

import io.cobble.Config;
import io.cobble.DirectDeleteBatch;
import io.cobble.DirectIoUtils;
import io.cobble.MemoryUsage;
import io.cobble.MetricSample;
import io.cobble.NativeLoader;
import io.cobble.NativeObject;
import io.cobble.PendingSnapshot;
import io.cobble.RecoveryMode;
import io.cobble.RescaleOptions;
import io.cobble.ShardSnapshot;
import io.cobble.internal.DirectChunkedOutputStream;
import io.cobble.internal.StreamingLookupBuffer;
import io.cobble.internal.StreamingWriteBuffer;

import java.nio.Buffer;
import java.nio.ByteBuffer;
import java.util.List;
import java.util.Locale;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;

/**
 * A structured database with typed column support (Bytes and List).
 *
 * <p>Wraps an underlying sharded Cobble DB and provides typed read/write interfaces that
 * automatically encode/decode column values according to the schema.
 *
 * <p>Example:
 *
 * <pre>{@code
 * Db db = Db.open(config);
 * db.updateSchema()
 *     .addListColumn(1, ListConfig.of(100, ListRetainMode.LAST))
 *     .commit();
 *
 * // Write bytes to column 0
 * db.put(0, key, 0, ColumnValue.ofBytes(data));
 *
 * // Write list elements to column 1
 * db.put(0, key, 1, ColumnValue.ofList(new byte[][] { elem1, elem2 }));
 *
 * // Merge (append) to list
 * db.merge(0, key, 1, ColumnValue.ofList(new byte[][] { elem3 }));
 *
 * // Read typed row
 * Row row = db.get(0, key);
 * byte[] bytesVal = row.getBytes(0);
 * byte[][] listVal = row.getList(1);
 * }</pre>
 */
public final class Db extends NativeObject {
    private static volatile DirectBufferPool directBufferPool = DirectBufferPool.defaults();

    private Db(long nativeHandle) {
        super(nativeHandle);
    }

    /**
     * Configure pooled direct IO buffers used by direct read methods.
     *
     * <p>Only pool expansion is allowed. Shrinking either buffer size or max pool size returns
     * {@code false}.
     */
    public static synchronized boolean configureDirectBufferPool(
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
            throw new IllegalStateException("failed to load direct buffer pool config from db");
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

    private static Db wrapOpenedDb(long nativeHandle) {
        Db db = new Db(nativeHandle);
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

    // ── open / restore / resume ───────────────────────────────────────────

    /** Open a structured DB from a config file path. */
    public static Db open(String configPath) {
        NativeLoader.load();
        long h = openHandle(configPath);
        if (h == 0L) {
            throw new IllegalStateException("failed to open structured db");
        }
        return wrapOpenedDb(h);
    }

    /** Open a structured DB from a config file path with an explicit bucket range. */
    public static Db open(String configPath, int rangeStartInclusive, int rangeEndInclusive) {
        NativeLoader.load();
        long h = openHandleWithRange(configPath, rangeStartInclusive, rangeEndInclusive);
        if (h == 0L) {
            throw new IllegalStateException("failed to open structured db with bucket range");
        }
        return wrapOpenedDb(h);
    }

    /** Open a structured DB from Java {@link Config}. */
    public static Db open(Config config) {
        if (config == null) {
            throw new IllegalArgumentException("config must not be null");
        }
        NativeLoader.load();
        String configJson = config.toJson();
        long h = openHandleFromJson(configJson);
        if (h == 0L) {
            throw new IllegalStateException("failed to open structured db from config json");
        }
        return wrapOpenedDb(h);
    }

    /** Open a structured DB from Java {@link Config} with an explicit bucket range. */
    public static Db open(Config config, int rangeStartInclusive, int rangeEndInclusive) {
        if (config == null) {
            throw new IllegalArgumentException("config must not be null");
        }
        NativeLoader.load();
        String configJson = config.toJson();
        long h = openHandleFromJsonWithRange(configJson, rangeStartInclusive, rangeEndInclusive);
        if (h == 0L) {
            throw new IllegalStateException(
                    "failed to open structured db from config json with bucket range");
        }
        return wrapOpenedDb(h);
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

    /**
     * Import into a fresh DB identity. Null ranges select all source buckets. Persistent modes
     * require the caller to retain source files.
     */
    public static Db openNewWithSnapshot(
            String configPath,
            String sourceDbId,
            long snapshotId,
            int[] rangeStartsInclusive,
            int[] rangeEndsInclusive,
            ImportStorageMode storageMode) {
        if (storageMode == null) throw new IllegalArgumentException("storageMode must not be null");
        NativeLoader.load();
        long handle =
                openNewWithSnapshotHandle(
                        configPath,
                        sourceDbId,
                        snapshotId,
                        rangeStartsInclusive,
                        rangeEndsInclusive,
                        storageMode.ordinal());
        if (handle == 0L) throw new IllegalStateException("failed to import db");
        return wrapOpenedDb(handle);
    }

    /**
     * Import into a fresh DB identity. Null ranges select all source buckets. Persistent modes
     * require the caller to retain source files.
     */
    public static Db openNewWithSnapshot(
            Config config,
            String sourceDbId,
            long snapshotId,
            int[] rangeStartsInclusive,
            int[] rangeEndsInclusive,
            ImportStorageMode storageMode) {
        if (config == null) throw new IllegalArgumentException("config must not be null");
        if (storageMode == null) throw new IllegalArgumentException("storageMode must not be null");
        NativeLoader.load();
        long handle =
                openNewWithSnapshotHandleFromJson(
                        config.toJson(),
                        sourceDbId,
                        snapshotId,
                        rangeStartsInclusive,
                        rangeEndsInclusive,
                        storageMode.ordinal());
        if (handle == 0L) throw new IllegalStateException("failed to import db");
        return wrapOpenedDb(handle);
    }

    /**
     * Import into a fresh DB identity. Null ranges select all source buckets. Persistent modes
     * require the caller to retain source files.
     */
    public static Db openNewWithManifestPath(
            String configPath,
            String manifestPath,
            int[] rangeStartsInclusive,
            int[] rangeEndsInclusive,
            ImportStorageMode storageMode) {
        if (storageMode == null) throw new IllegalArgumentException("storageMode must not be null");
        NativeLoader.load();
        long handle =
                openNewWithManifestPathHandle(
                        configPath,
                        manifestPath,
                        rangeStartsInclusive,
                        rangeEndsInclusive,
                        storageMode.ordinal());
        if (handle == 0L) throw new IllegalStateException("failed to import db");
        return wrapOpenedDb(handle);
    }

    /**
     * Import into a fresh DB identity. Null ranges select all source buckets. Persistent modes
     * require the caller to retain source files.
     */
    public static Db openNewWithManifestPath(
            Config config,
            String manifestPath,
            int[] rangeStartsInclusive,
            int[] rangeEndsInclusive,
            ImportStorageMode storageMode) {
        if (config == null) throw new IllegalArgumentException("config must not be null");
        if (storageMode == null) throw new IllegalArgumentException("storageMode must not be null");
        NativeLoader.load();
        long handle =
                openNewWithManifestPathHandleFromJson(
                        config.toJson(),
                        manifestPath,
                        rangeStartsInclusive,
                        rangeEndsInclusive,
                        storageMode.ordinal());
        if (handle == 0L) throw new IllegalStateException("failed to import db");
        return wrapOpenedDb(handle);
    }

    /** Resume a structured DB from existing folder state. Schema is auto-loaded. */
    public static Db resume(String configPath, String dbId) {
        NativeLoader.load();
        long h = resumeHandle(configPath, dbId);
        if (h == 0L) {
            throw new IllegalStateException("failed to resume structured db");
        }
        return wrapOpenedDb(h);
    }

    /** Resume a structured DB with explicit WAL recovery behavior. */
    public static Db resume(String configPath, String dbId, RecoveryMode recoveryMode) {
        if (recoveryMode == null) {
            throw new IllegalArgumentException("recoveryMode must not be null");
        }
        NativeLoader.load();
        long h = resumeHandleWithRecoveryMode(configPath, dbId, recoveryMode.ordinal());
        if (h == 0L) {
            throw new IllegalStateException("failed to resume structured db with recovery mode");
        }
        return wrapOpenedDb(h);
    }

    /** Resume a structured DB from existing folder state. Schema is auto-loaded. */
    public static Db resume(Config config, String dbId) {
        if (config == null) {
            throw new IllegalArgumentException("config must not be null");
        }
        NativeLoader.load();
        String configJson = config.toJson();
        long h = resumeHandleFromJson(configJson, dbId);
        if (h == 0L) {
            throw new IllegalStateException("failed to resume structured db from config json");
        }
        return wrapOpenedDb(h);
    }

    /** Resume a structured DB with explicit WAL recovery behavior. */
    public static Db resume(Config config, String dbId, RecoveryMode recoveryMode) {
        if (config == null) {
            throw new IllegalArgumentException("config must not be null");
        }
        if (recoveryMode == null) {
            throw new IllegalArgumentException("recoveryMode must not be null");
        }
        NativeLoader.load();
        long h =
                resumeHandleFromJsonWithRecoveryMode(config.toJson(), dbId, recoveryMode.ordinal());
        if (h == 0L) {
            throw new IllegalStateException(
                    "failed to resume structured db from config json with recovery mode");
        }
        return wrapOpenedDb(h);
    }

    /** Resume a structured DB from an exact snapshot without replaying WAL. */
    public static Db resumeFromSnapshot(String configPath, long snapshotId, String dbId) {
        NativeLoader.load();
        long h = resumeFromSnapshotHandle(configPath, snapshotId, dbId);
        if (h == 0L) {
            throw new IllegalStateException("failed to resume structured db from snapshot");
        }
        return wrapOpenedDb(h);
    }

    /** Resume a selected structured snapshot with explicit WAL recovery behavior. */
    public static Db resumeFromSnapshot(
            String configPath, long snapshotId, String dbId, RecoveryMode recoveryMode) {
        if (recoveryMode == null) {
            throw new IllegalArgumentException("recoveryMode must not be null");
        }
        NativeLoader.load();
        long h =
                resumeFromSnapshotHandleWithRecoveryMode(
                        configPath, snapshotId, dbId, recoveryMode.ordinal());
        if (h == 0L) {
            throw new IllegalStateException(
                    "failed to resume structured db from snapshot with recovery mode");
        }
        return wrapOpenedDb(h);
    }

    /** Resume a structured DB from an exact snapshot without replaying WAL. */
    public static Db resumeFromSnapshot(Config config, long snapshotId, String dbId) {
        if (config == null) {
            throw new IllegalArgumentException("config must not be null");
        }
        NativeLoader.load();
        long h = resumeFromSnapshotHandleFromJson(config.toJson(), snapshotId, dbId);
        if (h == 0L) {
            throw new IllegalStateException(
                    "failed to resume structured db from snapshot config json");
        }
        return wrapOpenedDb(h);
    }

    /** Resume a selected structured snapshot with explicit WAL recovery behavior. */
    public static Db resumeFromSnapshot(
            Config config, long snapshotId, String dbId, RecoveryMode recoveryMode) {
        if (config == null) {
            throw new IllegalArgumentException("config must not be null");
        }
        if (recoveryMode == null) {
            throw new IllegalArgumentException("recoveryMode must not be null");
        }
        NativeLoader.load();
        long h =
                resumeFromSnapshotHandleFromJsonWithRecoveryMode(
                        config.toJson(), snapshotId, dbId, recoveryMode.ordinal());
        if (h == 0L) {
            throw new IllegalStateException(
                    "failed to resume structured db from snapshot config json with recovery mode");
        }
        return wrapOpenedDb(h);
    }

    /** Expand bucket ownership by importing data from another shard snapshot. */
    public long expandBucket(
            String sourceDbId,
            long snapshotId,
            int[] rangeStartsInclusive,
            int[] rangeEndsInclusive) {
        return expandBucket(
                sourceDbId,
                snapshotId,
                rangeStartsInclusive,
                rangeEndsInclusive,
                ImportStorageMode.ADOPT_ASYNC);
    }

    /** Expand bucket ownership with an explicit imported-file storage policy. */
    public long expandBucket(
            String sourceDbId,
            long snapshotId,
            int[] rangeStartsInclusive,
            int[] rangeEndsInclusive,
            ImportStorageMode storageMode) {
        return expandBucket(
                sourceDbId,
                snapshotId,
                rangeStartsInclusive,
                rangeEndsInclusive,
                storageMode,
                new RescaleOptions());
    }

    /** Expand with snapshot options, returning the source snapshot ID. */
    public long expandBucket(
            String sourceDbId,
            long snapshotId,
            int[] rangeStartsInclusive,
            int[] rangeEndsInclusive,
            ImportStorageMode storageMode,
            RescaleOptions options) {
        if (storageMode == null) {
            throw new IllegalArgumentException("storageMode must not be null");
        }
        if (options == null) {
            throw new IllegalArgumentException("options must not be null");
        }
        return expandBucket(
                nativeHandle,
                sourceDbId,
                snapshotId,
                rangeStartsInclusive,
                rangeEndsInclusive,
                storageMode.ordinal(),
                options.snapshotBefore,
                options.snapshotAfter);
    }

    /** Expand bucket ownership from the latest retained snapshot of the source DB. */
    public long expandBucket(
            String sourceDbId, int[] rangeStartsInclusive, int[] rangeEndsInclusive) {
        return expandBucket(
                sourceDbId,
                -1L,
                rangeStartsInclusive,
                rangeEndsInclusive,
                ImportStorageMode.ADOPT_ASYNC);
    }

    /**
     * Expand bucket ownership from an explicit source manifest location. The source metadata volume
     * must be configured (READONLY is supported); credentials are taken from that configuration.
     */
    public long expandBucketFromManifest(
            String sourceDbId,
            String sourceManifestPath,
            int[] rangeStartsInclusive,
            int[] rangeEndsInclusive,
            ImportStorageMode storageMode) {
        return expandBucketFromManifest(
                sourceDbId,
                sourceManifestPath,
                rangeStartsInclusive,
                rangeEndsInclusive,
                storageMode,
                new RescaleOptions());
    }

    /** Expand from a manifest with snapshot options, returning the source snapshot ID. */
    public long expandBucketFromManifest(
            String sourceDbId,
            String sourceManifestPath,
            int[] rangeStartsInclusive,
            int[] rangeEndsInclusive,
            ImportStorageMode storageMode,
            RescaleOptions options) {
        if (storageMode == null) {
            throw new IllegalArgumentException("storageMode must not be null");
        }
        if (options == null) {
            throw new IllegalArgumentException("options must not be null");
        }
        return expandBucketFromManifest(
                nativeHandle,
                sourceDbId,
                sourceManifestPath,
                rangeStartsInclusive,
                rangeEndsInclusive,
                storageMode.ordinal(),
                options.snapshotBefore,
                options.snapshotAfter);
    }

    /** Wait for asynchronous import adoption to finish, for both new DBs and expansion. */
    public void waitForImportAdoption(long timeoutMillis) {
        waitForImportAdoption(nativeHandle, timeoutMillis);
    }

    /** Shrink bucket ownership by removing the given ranges from the current DB. */
    public long shrinkBucket(int[] rangeStartsInclusive, int[] rangeEndsInclusive) {
        return shrinkBucket(rangeStartsInclusive, rangeEndsInclusive, new RescaleOptions());
    }

    /**
     * Shrink with snapshot options.
     *
     * @return the pre-operation snapshot ID, or -1 when no pre-operation snapshot was created
     */
    public long shrinkBucket(
            int[] rangeStartsInclusive, int[] rangeEndsInclusive, RescaleOptions options) {
        if (options == null) {
            throw new IllegalArgumentException("options must not be null");
        }
        return shrinkBucket(
                nativeHandle,
                rangeStartsInclusive,
                rangeEndsInclusive,
                options.snapshotBefore,
                options.snapshotAfter);
    }

    // ── typed write operations ────────────────────────────────────────────

    /**
     * Put a typed column value for a key.
     *
     * <p>For bytes columns, use {@link ColumnValue#ofBytes(byte[])}. For list columns, use {@link
     * ColumnValue#ofList(byte[][])}.
     */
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

    /**
     * Put one bytes column value with direct ByteBuffer input.
     *
     * <p>The key/value buffers are caller-owned and can be reused by the caller across invocations.
     */
    public void putDirectWithOptions(
            int bucket,
            ByteBuffer keyBuffer,
            int keyLength,
            int column,
            ByteBuffer valueBuffer,
            int valueLength,
            WriteOptions options) {
        if (keyBuffer == null || !keyBuffer.isDirect()) {
            throw new IllegalArgumentException("keyBuffer must be a direct ByteBuffer");
        }
        if (valueBuffer == null || !valueBuffer.isDirect()) {
            throw new IllegalArgumentException("valueBuffer must be a direct ByteBuffer");
        }
        if (keyLength < 0 || keyLength > keyBuffer.capacity()) {
            throw new IllegalArgumentException("keyLength out of range: " + keyLength);
        }
        if (valueLength < 0 || valueLength > valueBuffer.capacity()) {
            throw new IllegalArgumentException("valueLength out of range: " + valueLength);
        }
        long woh = options == null ? 0L : options.getNativeHandle();
        putBytesDirectWithOptions(
                nativeHandle,
                bucket,
                keyBuffer,
                DirectIoUtils.directAddress(keyBuffer),
                keyBuffer.capacity(),
                keyLength,
                column,
                valueBuffer,
                DirectIoUtils.directAddress(valueBuffer),
                valueBuffer.capacity(),
                valueLength,
                woh);
    }

    /** Writes all byte-column pairs in one native call. The reusable batch is not cleared. */
    public void putDirectBatchWithOptions(
            int bucket, int column, DirectWriteBatch batch, WriteOptions options) {
        writeDirectBatch(false, bucket, column, batch, options);
    }

    /**
     * Merges byte-column operands in insertion order, including duplicate keys. Failures can leave
     * a prefix applied; the batch is not a transaction.
     */
    public void mergeDirectBatchWithOptions(
            int bucket, int column, DirectWriteBatch batch, WriteOptions options) {
        writeDirectBatch(true, bucket, column, batch, options);
    }

    private void writeDirectBatch(
            boolean merge, int bucket, int column, DirectWriteBatch batch, WriteOptions options) {
        if (batch.isEmpty()) {
            return;
        }
        ByteBuffer encoded = batch.encodedBuffer();
        long address = DirectIoUtils.directAddress(encoded);
        long optionsHandle = options == null ? 0L : options.getNativeHandle();
        if (merge) {
            mergeBytesDirectBatchWithOptions(
                    nativeHandle,
                    bucket,
                    column,
                    encoded,
                    address,
                    encoded.capacity(),
                    encoded.position(),
                    batch.size(),
                    optionsHandle);
        } else {
            putBytesDirectBatchWithOptions(
                    nativeHandle,
                    bucket,
                    column,
                    encoded,
                    address,
                    encoded.capacity(),
                    encoded.position(),
                    batch.size(),
                    optionsHandle);
        }
    }

    /** Streams byte-column puts, flushing completed entries at the configured size threshold. */
    public StreamingWriteBatch streamingWriteBatch(
            int bucket, int column, WriteOptions options, int bufferSizeBytes) {
        return new StreamingWriteBatch(
                bufferSizeBytes,
                entries -> writeStreamingBatch(false, bucket, column, options, entries));
    }

    /**
     * Streams byte-column merges in insertion order, with the same boundaries as
     * streamingWriteBatch.
     */
    public StreamingWriteBatch streamingMergeBatch(
            int bucket, int column, WriteOptions options, int bufferSizeBytes) {
        return new StreamingWriteBatch(
                bufferSizeBytes,
                entries -> writeStreamingBatch(true, bucket, column, options, entries));
    }

    private void writeStreamingBatch(
            boolean merge,
            int bucket,
            int column,
            WriteOptions options,
            StreamingWriteBuffer.Entries entries) {
        DirectChunkedOutputStream chunks = entries.chunks();
        long[] addresses = chunks.addresses();
        int[] lengths = chunks.lengths();
        long optionsHandle = options == null ? 0L : options.getNativeHandle();
        if (merge) {
            mergeBytesDirectChunksWithOptions(
                    nativeHandle,
                    bucket,
                    column,
                    chunks,
                    addresses,
                    lengths,
                    entries.keyLengths(),
                    entries.valueLengths(),
                    entries.entryCount(),
                    optionsHandle);
        } else {
            putBytesDirectChunksWithOptions(
                    nativeHandle,
                    bucket,
                    column,
                    chunks,
                    addresses,
                    lengths,
                    entries.keyLengths(),
                    entries.valueLengths(),
                    entries.entryCount(),
                    optionsHandle);
        }
    }

    /**
     * Merge one bytes column value with direct ByteBuffer input.
     *
     * <p>The key/value buffers are caller-owned and can be reused by the caller across invocations.
     */
    public void mergeDirectWithOptions(
            int bucket,
            ByteBuffer keyBuffer,
            int keyLength,
            int column,
            ByteBuffer valueBuffer,
            int valueLength,
            WriteOptions options) {
        if (keyBuffer == null || !keyBuffer.isDirect()) {
            throw new IllegalArgumentException("keyBuffer must be a direct ByteBuffer");
        }
        if (valueBuffer == null || !valueBuffer.isDirect()) {
            throw new IllegalArgumentException("valueBuffer must be a direct ByteBuffer");
        }
        if (keyLength < 0 || keyLength > keyBuffer.capacity()) {
            throw new IllegalArgumentException("keyLength out of range: " + keyLength);
        }
        if (valueLength < 0 || valueLength > valueBuffer.capacity()) {
            throw new IllegalArgumentException("valueLength out of range: " + valueLength);
        }
        long woh = options == null ? 0L : options.getNativeHandle();
        mergeBytesDirectWithOptions(
                nativeHandle,
                bucket,
                keyBuffer,
                DirectIoUtils.directAddress(keyBuffer),
                keyBuffer.capacity(),
                keyLength,
                column,
                valueBuffer,
                DirectIoUtils.directAddress(valueBuffer),
                valueBuffer.capacity(),
                valueLength,
                woh);
    }

    /**
     * Put one pre-encoded Cobble list payload with caller-owned direct buffers.
     *
     * <p>{@code encodedListBuffer[0..encodedListLength)} must already match Cobble core list value
     * encoding for the target list column.
     */
    public void putEncodedListDirectWithOptions(
            int bucket,
            ByteBuffer keyBuffer,
            int keyLength,
            int column,
            ByteBuffer encodedListBuffer,
            int encodedListLength,
            WriteOptions options) {
        if (keyBuffer == null || !keyBuffer.isDirect()) {
            throw new IllegalArgumentException("keyBuffer must be a direct ByteBuffer");
        }
        if (encodedListBuffer == null || !encodedListBuffer.isDirect()) {
            throw new IllegalArgumentException("encodedListBuffer must be a direct ByteBuffer");
        }
        if (keyLength < 0 || keyLength > keyBuffer.capacity()) {
            throw new IllegalArgumentException("keyLength out of range: " + keyLength);
        }
        if (encodedListLength < 0 || encodedListLength > encodedListBuffer.capacity()) {
            throw new IllegalArgumentException(
                    "encodedListLength out of range: " + encodedListLength);
        }
        long woh = options == null ? 0L : options.getNativeHandle();
        putEncodedListDirectWithOptions(
                nativeHandle,
                bucket,
                keyBuffer,
                DirectIoUtils.directAddress(keyBuffer),
                keyBuffer.capacity(),
                keyLength,
                column,
                encodedListBuffer,
                DirectIoUtils.directAddress(encodedListBuffer),
                encodedListBuffer.capacity(),
                encodedListLength,
                woh);
    }

    /**
     * Merge a typed column value for a key.
     *
     * <p>For list columns, merge appends the given elements to the list.
     */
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

    /**
     * Merge one pre-encoded Cobble list payload with caller-owned direct buffers.
     *
     * <p>{@code encodedListBuffer[0..encodedListLength)} must already match Cobble core list value
     * encoding for the target list column.
     */
    public void mergeEncodedListDirectWithOptions(
            int bucket,
            ByteBuffer keyBuffer,
            int keyLength,
            int column,
            ByteBuffer encodedListBuffer,
            int encodedListLength,
            WriteOptions options) {
        if (keyBuffer == null || !keyBuffer.isDirect()) {
            throw new IllegalArgumentException("keyBuffer must be a direct ByteBuffer");
        }
        if (encodedListBuffer == null || !encodedListBuffer.isDirect()) {
            throw new IllegalArgumentException("encodedListBuffer must be a direct ByteBuffer");
        }
        if (keyLength < 0 || keyLength > keyBuffer.capacity()) {
            throw new IllegalArgumentException("keyLength out of range: " + keyLength);
        }
        if (encodedListLength < 0 || encodedListLength > encodedListBuffer.capacity()) {
            throw new IllegalArgumentException(
                    "encodedListLength out of range: " + encodedListLength);
        }
        long woh = options == null ? 0L : options.getNativeHandle();
        mergeEncodedListDirectWithOptions(
                nativeHandle,
                bucket,
                keyBuffer,
                DirectIoUtils.directAddress(keyBuffer),
                keyBuffer.capacity(),
                keyLength,
                column,
                encodedListBuffer,
                DirectIoUtils.directAddress(encodedListBuffer),
                encodedListBuffer.capacity(),
                encodedListLength,
                woh);
    }

    /**
     * Deletes one column using the direct buffer prefix {@code [0, keyLength)}. The key is borrowed
     * only for this call; its position and limit are unchanged.
     */
    public void deleteDirectWithOptions(
            int bucket, ByteBuffer keyBuffer, int keyLength, int column, WriteOptions options) {
        if (keyBuffer == null || !keyBuffer.isDirect()) {
            throw new IllegalArgumentException("keyBuffer must be a direct ByteBuffer");
        }
        if (keyLength < 0 || keyLength > keyBuffer.capacity()) {
            throw new IllegalArgumentException("keyLength out of range: " + keyLength);
        }
        deleteDirectNative(
                nativeHandle,
                bucket,
                column,
                keyBuffer,
                DirectIoUtils.directAddress(keyBuffer),
                keyBuffer.capacity(),
                keyLength,
                0,
                options == null ? 0L : options.getNativeHandle());
    }

    /**
     * Deletes one column for every key in this batch without clearing the batch. A storage error
     * may leave a prefix applied; the batch is not a transaction.
     */
    public void deleteDirectBatchWithOptions(
            int bucket, int column, DirectDeleteBatch batch, WriteOptions options) {
        if (batch == null) {
            throw new NullPointerException("batch");
        }
        if (batch.isEmpty()) {
            return;
        }
        ByteBuffer encoded = batch.encodedBuffer();
        deleteDirectNative(
                nativeHandle,
                bucket,
                column,
                encoded,
                DirectIoUtils.directAddress(encoded),
                encoded.capacity(),
                encoded.remaining(),
                batch.size(),
                options == null ? 0L : options.getNativeHandle());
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

    // ── typed read operations ─────────────────────────────────────────────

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

    /**
     * Get one encoded structured row through key bytes.
     *
     * <p>The input key and encoded row payload share one IO buffer. The binding keeps a reusable
     * direct buffer pool (default 2KB) for this path, and returns a stable larger direct-buffer
     * copy when the encoded row does not fit in the pooled one.
     */
    public DirectEncodedRow getDirectEncodedRowWithOptions(
            int bucket, byte[] key, ReadOptions options) {
        EncodedDirectResult encoded = readEncodedDirectResult(bucket, key, options);
        return encoded == null
                ? null
                : new DirectEncodedRow(
                        encoded.buffer, encoded.address, encoded.length, encoded.releaser);
    }

    /**
     * Get columns for a key through direct ByteBuffer IO.
     *
     * <p>Returns decoded column views backed by one encoded direct row payload.
     *
     * @return direct row, or null if key does not exist
     */
    public DirectRow getDirectWithOptions(int bucket, byte[] key, ReadOptions options) {
        EncodedDirectResult encoded = readEncodedDirectResult(bucket, key, options);
        if (encoded == null) {
            return null;
        }
        return DirectRow.decode(encoded.buffer, encoded.length, encoded.releaser);
    }

    /**
     * Get columns for a key via caller-owned direct key buffer.
     *
     * <p>Key bytes are read from {@code keyBuffer[0..keyBuffer.limit())}.
     */
    public DirectRow getDirectWithOptions(int bucket, ByteBuffer keyBuffer, ReadOptions options) {
        if (keyBuffer == null || !keyBuffer.isDirect()) {
            throw new IllegalArgumentException("keyBuffer must be a direct ByteBuffer");
        }
        return getDirectWithOptions(bucket, keyBuffer, ((Buffer) keyBuffer).limit(), options);
    }

    /**
     * Get one encoded structured row through caller-owned direct key buffer.
     *
     * <p>The returned payload uses the same encoded row format consumed by {@link DirectRow#decode}
     * and remains valid until {@link DirectEncodedRow#close()}.
     */
    public DirectEncodedRow getDirectEncodedRowWithOptions(
            int bucket, ByteBuffer keyBuffer, ReadOptions options) {
        if (keyBuffer == null || !keyBuffer.isDirect()) {
            throw new IllegalArgumentException("keyBuffer must be a direct ByteBuffer");
        }
        return getDirectEncodedRowWithOptions(
                bucket, keyBuffer, ((Buffer) keyBuffer).limit(), options);
    }

    /**
     * Compatibility overload that treats {@code keyBuffer[0..keyLength)} as key bytes.
     *
     * <p>The caller must close returned rows to release pooled buffers.
     */
    public DirectEncodedRow getDirectEncodedRowWithOptions(
            int bucket, ByteBuffer keyBuffer, int keyLength, ReadOptions options) {
        EncodedDirectResult encoded =
                readEncodedDirectResult(bucket, keyBuffer, keyLength, options);
        return encoded == null
                ? null
                : new DirectEncodedRow(
                        encoded.buffer, encoded.address, encoded.length, encoded.releaser);
    }

    /**
     * @deprecated Use {@link #getDirectEncodedRowWithOptions(int, ByteBuffer, ReadOptions)}.
     */
    @Deprecated
    public DirectEncodedRow getEncodedDirectRowWithOptions(
            int bucket, ByteBuffer keyBuffer, ReadOptions options) {
        return getDirectEncodedRowWithOptions(bucket, keyBuffer, options);
    }

    /**
     * @deprecated Use {@link #getDirectEncodedRowWithOptions(int, ByteBuffer, int, ReadOptions)}.
     */
    @Deprecated
    public DirectEncodedRow getEncodedDirectRowWithOptions(
            int bucket, ByteBuffer keyBuffer, int keyLength, ReadOptions options) {
        return getDirectEncodedRowWithOptions(bucket, keyBuffer, keyLength, options);
    }

    /** Compatibility overload that treats {@code keyBuffer[0..keyLength)} as key bytes. */
    public DirectRow getDirectWithOptions(
            int bucket, ByteBuffer keyBuffer, int keyLength, ReadOptions options) {
        EncodedDirectResult encoded =
                readEncodedDirectResult(bucket, keyBuffer, keyLength, options);
        if (encoded == null) {
            return null;
        }
        return DirectRow.decode(encoded.buffer, encoded.length, encoded.releaser);
    }

    /**
     * Open a structured scan cursor within [startKeyInclusive, endKeyExclusive).
     *
     * <p>Each batch from the cursor yields typed {@link Row} objects. Passing {@code null} for
     * either bound leaves that side open.
     */
    public ScanCursor scan(int bucket, byte[] startKeyInclusive, byte[] endKeyExclusive) {
        return scanWithOptions(bucket, startKeyInclusive, endKeyExclusive, null);
    }

    /**
     * Open a structured scan cursor in a specific column family.
     *
     * <p>Passing {@code null} for either bound leaves that side open.
     */
    public ScanCursor scan(
            int bucket, byte[] startKeyInclusive, byte[] endKeyExclusive, String columnFamily) {
        try (ScanOptions options = new ScanOptions().columnFamily(columnFamily)) {
            return scanWithOptions(bucket, startKeyInclusive, endKeyExclusive, options);
        }
    }

    /**
     * Open a structured scan cursor with explicit scan options.
     *
     * <p>Passing {@code null} for either bound leaves that side open.
     */
    public ScanCursor scanWithOptions(
            int bucket, byte[] startKeyInclusive, byte[] endKeyExclusive, ScanOptions options) {
        return new ScanCursor(openScanHandle(bucket, startKeyInclusive, endKeyExclusive, options));
    }

    /** Opens a direct cursor with optional heap key bounds and borrowed direct output rows. */
    public DirectScanCursor scanDirectWithOptions(
            int bucket, byte[] startKeyInclusive, byte[] endKeyExclusive, ScanOptions options) {
        return new DirectScanCursor(
                openScanHandle(bucket, startKeyInclusive, endKeyExclusive, options),
                directBufferPool);
    }

    private long openScanHandle(
            int bucket, byte[] startKeyInclusive, byte[] endKeyExclusive, ScanOptions options) {
        long soh = options == null ? 0L : options.getNativeHandle();
        long h =
                openStructuredScanCursor(
                        nativeHandle, bucket, startKeyInclusive, endKeyExclusive, soh);
        if (h == 0L) {
            throw new IllegalStateException("failed to open structured scan cursor");
        }
        return h;
    }

    /**
     * Open a structured direct scan cursor with caller-owned direct range buffers.
     *
     * <p>The direct cursor reuses a pooled direct buffer and returns rows or batches without JNI
     * byte[] materialization. Each returned row stays valid only until the cursor advances again or
     * closes. Passing {@code null} for either bound leaves that side open; when absent, the
     * matching length must be {@code 0}.
     */
    public DirectScanCursor scanDirectWithOptions(
            int bucket,
            ByteBuffer startKeyInclusive,
            int startKeyLength,
            ByteBuffer endKeyExclusive,
            int endKeyLength,
            ScanOptions options) {
        validateOptionalDirectScanBound("startKeyInclusive", startKeyInclusive, startKeyLength);
        validateOptionalDirectScanBound("endKeyExclusive", endKeyExclusive, endKeyLength);
        long soh = options == null ? 0L : options.getNativeHandle();
        long h =
                openStructuredDirectScanCursor(
                        nativeHandle,
                        bucket,
                        startKeyInclusive,
                        directAddressOrMissing(startKeyInclusive),
                        startKeyLength,
                        endKeyExclusive,
                        directAddressOrMissing(endKeyExclusive),
                        endKeyLength,
                        soh);
        if (h == 0L) {
            throw new IllegalStateException("failed to open structured direct scan cursor");
        }
        return new DirectScanCursor(h, directBufferPool);
    }

    private static void validateOptionalDirectScanBound(
            String name, ByteBuffer key, int keyLength) {
        if (key == null) {
            if (keyLength != 0) {
                throw new IllegalArgumentException(
                        name + "Length must be 0 when " + name + " is null");
            }
            return;
        }
        if (!key.isDirect()) {
            throw new IllegalArgumentException(name + " must be a direct ByteBuffer");
        }
        if (keyLength < 0 || keyLength > key.capacity()) {
            throw new IllegalArgumentException(name + "Length out of range: " + keyLength);
        }
    }

    private static long directAddressOrMissing(ByteBuffer key) {
        return key == null ? -1L : DirectIoUtils.directAddress(key);
    }

    private EncodedDirectResult readEncodedDirectResult(
            int bucket, byte[] key, ReadOptions options) {
        if (key == null) {
            throw new IllegalArgumentException("key must not be null");
        }
        long roh = options == null ? 0L : options.getNativeHandle();
        DirectBufferPool pool = directBufferPool;
        ByteBuffer pooled = pool.acquire();
        ByteBuffer ioBuffer = pooled;
        boolean retained = false;
        ByteBuffer ownedResult = null;
        try {
            if (key.length > ioBuffer.capacity()) {
                ioBuffer = ByteBuffer.allocateDirect(key.length);
            }
            DirectIoUtils.copyKey(ioBuffer, key);
            int encodedLength =
                    getEncodedDirectWithOptions(
                            nativeHandle,
                            bucket,
                            ioBuffer,
                            DirectIoUtils.directAddress(ioBuffer),
                            ioBuffer.capacity(),
                            key.length,
                            roh);
            if (encodedLength == 0) {
                return null;
            }
            ByteBuffer resultBuffer =
                    DirectIoUtils.resolveEncodedBuffer(
                            ioBuffer, encodedLength, Db::getLastDirectOverflowBuffer);
            int decodedLength = Math.abs(encodedLength);
            if (resultBuffer == pooled) {
                EncodedDirectResult result =
                        new EncodedDirectResult(
                                resultBuffer,
                                DirectIoUtils.directAddress(resultBuffer),
                                decodedLength,
                                () -> pool.release(pooled));
                retained = true;
                return result;
            }
            // JNI overflow buffers are thread-local scratch space. Copy before returning a
            // close-scoped Java view that may outlive the next JNI call on this thread.
            if (encodedLength < 0) {
                resultBuffer = DirectIoUtils.copyDirectPrefix(resultBuffer, decodedLength);
            }
            ownedResult = resultBuffer;
            ByteBuffer leasedBuffer = resultBuffer;
            EncodedDirectResult result =
                    new EncodedDirectResult(
                            resultBuffer,
                            DirectIoUtils.directAddress(resultBuffer),
                            decodedLength,
                            () -> DirectIoUtils.returnOverflowBuffer(leasedBuffer));
            pool.release(pooled);
            retained = true;
            return result;
        } finally {
            if (!retained) {
                pool.release(pooled);
                DirectIoUtils.returnOverflowBuffer(ownedResult);
            }
        }
    }

    private EncodedDirectResult readEncodedDirectResult(
            int bucket, ByteBuffer keyBuffer, int keyLength, ReadOptions options) {
        if (keyBuffer == null || !keyBuffer.isDirect()) {
            throw new IllegalArgumentException("keyBuffer must be a direct ByteBuffer");
        }
        if (keyLength < 0 || keyLength > keyBuffer.capacity()) {
            throw new IllegalArgumentException("keyLength out of range: " + keyLength);
        }
        long roh = options == null ? 0L : options.getNativeHandle();
        DirectBufferPool pool = directBufferPool;
        ByteBuffer pooled = pool.acquire();
        ByteBuffer ioBuffer = pooled;
        boolean retained = false;
        ByteBuffer ownedResult = null;
        try {
            if (keyLength > ioBuffer.capacity()) {
                ioBuffer = ByteBuffer.allocateDirect(keyLength);
            }
            DirectIoUtils.copyKey(ioBuffer, keyBuffer, keyLength);
            int encodedLength =
                    getEncodedDirectWithOptions(
                            nativeHandle,
                            bucket,
                            ioBuffer,
                            DirectIoUtils.directAddress(ioBuffer),
                            ioBuffer.capacity(),
                            keyLength,
                            roh);
            if (encodedLength == 0) {
                return null;
            }
            ByteBuffer resultBuffer =
                    DirectIoUtils.resolveEncodedBuffer(
                            ioBuffer, encodedLength, Db::getLastDirectOverflowBuffer);
            int decodedLength = Math.abs(encodedLength);
            if (resultBuffer == pooled) {
                EncodedDirectResult result =
                        new EncodedDirectResult(
                                resultBuffer,
                                DirectIoUtils.directAddress(resultBuffer),
                                decodedLength,
                                () -> pool.release(pooled));
                retained = true;
                return result;
            }
            // JNI overflow buffers are thread-local scratch space. Copy before returning a
            // close-scoped Java view that may outlive the next JNI call on this thread.
            if (encodedLength < 0) {
                resultBuffer = DirectIoUtils.copyDirectPrefix(resultBuffer, decodedLength);
            }
            ownedResult = resultBuffer;
            ByteBuffer leasedBuffer = resultBuffer;
            EncodedDirectResult result =
                    new EncodedDirectResult(
                            resultBuffer,
                            DirectIoUtils.directAddress(resultBuffer),
                            decodedLength,
                            () -> DirectIoUtils.returnOverflowBuffer(leasedBuffer));
            pool.release(pooled);
            retained = true;
            return result;
        } finally {
            if (!retained) {
                pool.release(pooled);
                DirectIoUtils.returnOverflowBuffer(ownedResult);
            }
        }
    }

    // Transfers one lease to one row. DirectRow/DirectEncodedRow already guard close, and
    // DirectRow.decode releases on failure, so the releaser needs no second atomic guard.
    private static final class EncodedDirectResult {
        private final ByteBuffer buffer;
        private final long address;
        private final int length;
        private final Runnable releaser;

        private EncodedDirectResult(
                ByteBuffer buffer, long address, int length, Runnable releaser) {
            this.buffer = buffer;
            this.address = address;
            this.length = length;
            this.releaser = releaser;
        }
    }

    /**
     * Read several keys in one batch via direct-buffer I/O (structured encoding).
     *
     * <p>Keys must be packed into {@code ioBuffer} using {@link
     * io.cobble.Db#packMultiGetKeys(int[], byte[][])}. The result payload is always non-empty: even
     * when every key is absent it carries {@code i32 num_keys} followed by a zero row length per
     * key. Format: {@code i32 num_keys}, then per key: {@code i32 row_payload_length} (0 = not
     * found) + row payload (same encoding as single structured get: tag 0=None, 1=Bytes, 2=List).
     *
     * @return encoded length (positive = in ioBuffer, negative = in overflow)
     */
    public int multiGetEncodedDirectWithOptions(ByteBuffer ioBuffer, ReadOptions options) {
        if (ioBuffer == null || !ioBuffer.isDirect()) {
            throw new IllegalArgumentException("ioBuffer must be a direct ByteBuffer");
        }
        long roh = options == null ? 0L : options.getNativeHandle();
        return multiGetEncodedDirectWithOptions(
                nativeHandle,
                ioBuffer,
                io.cobble.DirectIoUtils.directAddress(ioBuffer),
                ioBuffer.capacity(),
                roh);
    }

    /** Streams lookup keys and returns one projected bytes column in request order. */
    public StreamingMultiGet streamingMultiGet(ReadOptions options, int bufferSizeBytes) {
        return new StreamingMultiGet(bufferSizeBytes, keys -> readStreamingKeys(options, keys));
    }

    private int readStreamingKeys(ReadOptions options, StreamingLookupBuffer.Keys keys) {
        DirectChunkedOutputStream chunks = keys.chunks();
        ByteBuffer result = keys.resultBuffer();
        return multiGetBytesDirectChunksNative(
                nativeHandle,
                chunks,
                chunks.addresses(),
                chunks.lengths(),
                keys.buckets(),
                keys.keyLengths(),
                keys.keyCount(),
                result,
                DirectIoUtils.directAddress(result),
                result.capacity(),
                options == null ? 0L : options.getNativeHandle());
    }

    // ── metadata / time ───────────────────────────────────────────────────

    /** Return the DB runtime id. */
    public String id() {
        return id(nativeHandle);
    }

    /** Returns an immutable snapshot of the native Cobble metrics for this DB. */
    public List<MetricSample> metrics() {
        return parseMetricSamples(metricsJson(nativeHandle));
    }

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

    /**
     * Switch this active structured handle to an exact historical snapshot.
     *
     * <p>The call must not overlap reads or writes on this handle. It does not create a snapshot;
     * after a restart, call {@code resumeFromSnapshot} again until a later snapshot is published.
     */
    public void switchToSnapshot(long snapshotId) {
        switchToSnapshot(nativeHandle, snapshotId);
    }

    // ── snapshot lifecycle ────────────────────────────────────────────────

    /** Trigger snapshot creation asynchronously and return a future of shard snapshot. */
    public CompletableFuture<ShardSnapshot> asyncSnapshot() {
        return startAsyncSnapshot().future();
    }

    /** Trigger snapshot creation asynchronously and return both snapshot id and future. */
    public PendingSnapshot<ShardSnapshot> startAsyncSnapshot() {
        CompletableFuture<String> snapshotJsonFuture = new CompletableFuture<>();
        long snapshotId = asyncSnapshot(nativeHandle, snapshotJsonFuture);
        return new PendingSnapshot<>(
                snapshotId, snapshotJsonFuture.thenApply(ShardSnapshot::fromJson));
    }

    /** Export a completed snapshot into independent destination storage. */
    public io.cobble.ExportSnapshotHandle exportSnapshot(
            long snapshotId, Config.VolumeDescriptor destination) {
        return io.cobble.ExportSnapshotHandle.start(nativeHandle, snapshotId, destination, true);
    }

    /**
     * Capture current state as a standalone full snapshot without publishing an online snapshot.
     */
    public io.cobble.ExportSnapshotHandle snapshotTo(Config.VolumeDescriptor destination) {
        return io.cobble.ExportSnapshotHandle.startSnapshotTo(nativeHandle, destination, true);
    }

    /** Trigger snapshot creation and block until manifest is materialized. */
    public ShardSnapshot snapshot() {
        try {
            return asyncSnapshot().get();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("snapshot interrupted", e);
        } catch (ExecutionException e) {
            Throwable cause = e.getCause() == null ? e : e.getCause();
            if (cause instanceof RuntimeException) {
                throw (RuntimeException) cause;
            }
            throw new IllegalStateException("snapshot failed: " + cause.getMessage(), cause);
        }
    }

    /** Cancel an in-flight snapshot before manifest publication completes. */
    public boolean cancelSnapshot(long snapshotId) {
        return cancelSnapshot(nativeHandle, snapshotId);
    }

    /** Expire a snapshot and release related references. */
    public boolean expireSnapshot(long snapshotId) {
        return expireSnapshot(nativeHandle, snapshotId);
    }

    /** Retain a snapshot to avoid auto-expiration. */
    public boolean retainSnapshot(long snapshotId) {
        return retainSnapshot(nativeHandle, snapshotId);
    }

    /**
     * Mark every currently referenced READONLY file for asynchronous loading into primary storage.
     *
     * @return number of READONLY files marked by this call
     */
    public long loadReadonlyFilesToPrimary() {
        return loadReadonlyFilesToPrimary(nativeHandle);
    }

    /** Build a {@link ShardSnapshot} from a DB snapshot id. */
    public ShardSnapshot getShardSnapshot(long snapshotId) {
        return ShardSnapshot.fromJson(getShardSnapshotJson(nativeHandle, snapshotId));
    }

    // ── native methods ────────────────────────────────────────────────────

    @Override
    protected native void disposeInternal(long nativeHandle);

    private static native long openHandle(String configPath);

    private static native long openHandleWithRange(
            String configPath, int rangeStartInclusive, int rangeEndInclusive);

    private static native int[] directBufferPoolConfig(long nativeHandle);

    private static native long openHandleFromJson(String configJson);

    private static native long openHandleFromJsonWithRange(
            String configJson, int rangeStartInclusive, int rangeEndInclusive);

    private static native String currentSchemaJson(long nativeHandle);

    private static native long createSchemaBuilder(long nativeHandle);

    private static native long newPriorityQueue(long nativeHandle, String name);

    private static native long getPriorityQueue(long nativeHandle, String name);

    private static native long getOrNewPriorityQueue(long nativeHandle, String name);

    private static native long openNewWithSnapshotHandle(
            String config,
            String sourceDbId,
            long snapshotId,
            int[] rangeStartsInclusive,
            int[] rangeEndsInclusive,
            int storageMode);

    private static native long openNewWithSnapshotHandleFromJson(
            String config,
            String sourceDbId,
            long snapshotId,
            int[] rangeStartsInclusive,
            int[] rangeEndsInclusive,
            int storageMode);

    private static native long openNewWithManifestPathHandle(
            String config,
            String manifestPath,
            int[] rangeStartsInclusive,
            int[] rangeEndsInclusive,
            int storageMode);

    private static native long openNewWithManifestPathHandleFromJson(
            String config,
            String manifestPath,
            int[] rangeStartsInclusive,
            int[] rangeEndsInclusive,
            int storageMode);

    private static native long resumeHandle(String configPath, String dbId);

    private static native long resumeHandleFromJson(String configJson, String dbId);

    private static native long resumeHandleWithRecoveryMode(
            String configPath, String dbId, int recoveryMode);

    private static native long resumeHandleFromJsonWithRecoveryMode(
            String configJson, String dbId, int recoveryMode);

    private static native long resumeFromSnapshotHandle(
            String configPath, long snapshotId, String dbId);

    private static native long resumeFromSnapshotHandleFromJson(
            String configJson, long snapshotId, String dbId);

    private static native long resumeFromSnapshotHandleWithRecoveryMode(
            String configPath, long snapshotId, String dbId, int recoveryMode);

    private static native long resumeFromSnapshotHandleFromJsonWithRecoveryMode(
            String configJson, long snapshotId, String dbId, int recoveryMode);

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

    private static native void putBytesDirectWithOptions(
            long nativeHandle,
            int bucket,
            ByteBuffer keyOwner,
            long keyAddress,
            int keyCapacity,
            int keyLength,
            int column,
            ByteBuffer valueOwner,
            long valueAddress,
            int valueCapacity,
            int valueLength,
            long writeOptionsHandle);

    private static native void putBytesDirectBatchWithOptions(
            long nativeHandle,
            int bucket,
            int column,
            ByteBuffer encodedOwner,
            long encodedAddress,
            int encodedCapacity,
            int encodedLength,
            int entryCount,
            long writeOptionsHandle);

    private static native void putBytesDirectChunksWithOptions(
            long nativeHandle,
            int bucket,
            int column,
            Object chunksOwner,
            long[] chunkAddresses,
            int[] chunkLengths,
            int[] keyLengths,
            int[] valueLengths,
            int entryCount,
            long writeOptionsHandle);

    private static native void mergeBytesDirectBatchWithOptions(
            long nativeHandle,
            int bucket,
            int column,
            ByteBuffer encodedOwner,
            long encodedAddress,
            int encodedCapacity,
            int encodedLength,
            int entryCount,
            long writeOptionsHandle);

    private static native void mergeBytesDirectChunksWithOptions(
            long nativeHandle,
            int bucket,
            int column,
            Object chunksOwner,
            long[] chunkAddresses,
            int[] chunkLengths,
            int[] keyLengths,
            int[] valueLengths,
            int entryCount,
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

    private static native void mergeBytesDirectWithOptions(
            long nativeHandle,
            int bucket,
            ByteBuffer keyOwner,
            long keyAddress,
            int keyCapacity,
            int keyLength,
            int column,
            ByteBuffer valueOwner,
            long valueAddress,
            int valueCapacity,
            int valueLength,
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

    private static native void putEncodedListDirectWithOptions(
            long nativeHandle,
            int bucket,
            ByteBuffer keyOwner,
            long keyAddress,
            int keyCapacity,
            int keyLength,
            int column,
            ByteBuffer encodedListOwner,
            long encodedListAddress,
            int encodedListCapacity,
            int encodedListLength,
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

    private static native void mergeEncodedListDirectWithOptions(
            long nativeHandle,
            int bucket,
            ByteBuffer keyOwner,
            long keyAddress,
            int keyCapacity,
            int keyLength,
            int column,
            ByteBuffer encodedListOwner,
            long encodedListAddress,
            int encodedListCapacity,
            int encodedListLength,
            long writeOptionsHandle);

    private static native void deleteWithOptions(
            long nativeHandle, int bucket, byte[] key, int column, long writeOptionsHandle);

    private static native void deleteDirectNative(
            long nativeHandle,
            int bucket,
            int column,
            ByteBuffer bufferOwner,
            long bufferAddress,
            int bufferCapacity,
            int length,
            int count,
            long writeOptionsHandle);

    // typed get: returns Object[] where each element is null | byte[] | byte[][]
    private static native Object[] getTyped(long nativeHandle, int bucket, byte[] key);

    private static native Object[] getTypedWithOptions(
            long nativeHandle, int bucket, byte[] key, long readOptionsHandle);

    private static native Object[] multiGetTyped(
            long nativeHandle, int[] buckets, byte[][] keys, long readOptionsHandle);

    private static native int getEncodedDirectWithOptions(
            long nativeHandle,
            int bucket,
            ByteBuffer ioOwner,
            long ioAddress,
            int ioCapacity,
            int keyLength,
            long readOptionsHandle);

    private static native int multiGetEncodedDirectWithOptions(
            long nativeHandle,
            ByteBuffer ioOwner,
            long ioAddress,
            int ioCapacity,
            long readOptionsHandle);

    private static native int multiGetBytesDirectChunksNative(
            long nativeHandle,
            Object chunksOwner,
            long[] chunkAddresses,
            int[] chunkLengths,
            int[] buckets,
            int[] keyLengths,
            int keyCount,
            ByteBuffer resultOwner,
            long resultAddress,
            int resultCapacity,
            long readOptionsHandle);

    static native ByteBuffer getLastDirectOverflowBuffer();

    // typed scan
    private static native long openStructuredScanCursor(
            long nativeHandle,
            int bucket,
            byte[] startKeyInclusive,
            byte[] endKeyExclusive,
            long scanOptionsHandle);

    private static native long openStructuredDirectScanCursor(
            long nativeHandle,
            int bucket,
            ByteBuffer startKeyOwner,
            long startKeyAddress,
            int startKeyLength,
            ByteBuffer endKeyOwner,
            long endKeyAddress,
            int endKeyLength,
            long scanOptionsHandle);

    private static native String id(long nativeHandle);

    private static native String metricsJson(long nativeHandle);

    private static native int nowSeconds(long nativeHandle);

    private static native void setTime(long nativeHandle, int nextSeconds);

    private static native void switchMemtableType(
            long nativeHandle, String memtableType, boolean flushCurrent);

    private static native void reconfigureMemoryNative(
            long handle, long blockCacheSizeBytes, int memtableBufferCount);

    private static native MemoryUsage memoryUsageNative(long handle);

    private static native void switchToSnapshot(long nativeHandle, long snapshotId);

    private static native long asyncSnapshot(
            long nativeHandle, CompletableFuture<String> snapshotJsonFuture);

    private static native boolean cancelSnapshot(long nativeHandle, long snapshotId);

    private static native boolean expireSnapshot(long nativeHandle, long snapshotId);

    private static native boolean retainSnapshot(long nativeHandle, long snapshotId);

    private static native long loadReadonlyFilesToPrimary(long nativeHandle);

    private static native String getShardSnapshotJson(long nativeHandle, long snapshotId);

    private static native long expandBucket(
            long nativeHandle,
            String sourceDbId,
            long snapshotId,
            int[] rangeStartsInclusive,
            int[] rangeEndsInclusive,
            int storageMode,
            boolean snapshotBefore,
            boolean snapshotAfter);

    private static native long expandBucketFromManifest(
            long nativeHandle,
            String sourceDbId,
            String sourceManifestPath,
            int[] rangeStartsInclusive,
            int[] rangeEndsInclusive,
            int storageMode,
            boolean snapshotBefore,
            boolean snapshotAfter);

    private static native void waitForImportAdoption(long nativeHandle, long timeoutMillis);

    private static native long shrinkBucket(
            long nativeHandle,
            int[] rangeStartsInclusive,
            int[] rangeEndsInclusive,
            boolean snapshotBefore,
            boolean snapshotAfter);
}
