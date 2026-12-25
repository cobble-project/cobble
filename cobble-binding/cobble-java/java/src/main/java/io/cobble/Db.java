package io.cobble;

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
 * Java binding for writable Cobble database.
 *
 * <p>Use {@link #open(String)} or {@link #open(Config)} to create a DB instance, then call
 * put/get/delete operations. Remember to close with try-with-resources.
 */
public final class Db extends NativeObject {
    private static volatile DirectBufferPool directBufferPool = DirectBufferPool.defaults();

    static DirectBufferPool directBufferPool() {
        return directBufferPool;
    }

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

    /**
     * Open a writable DB from a config file path.
     *
     * @param configPath path to a JSON/YAML/TOML/INI config file
     * @return opened DB handle
     */
    public static Db open(String configPath) {
        NativeLoader.load();
        long nativeHandle = openHandle(configPath);
        if (nativeHandle == 0L) {
            throw new IllegalStateException("failed to open db");
        }
        return wrapOpenedDb(nativeHandle);
    }

    /** Open a writable DB from a config file path with an explicit bucket range. */
    public static Db open(String configPath, int rangeStartInclusive, int rangeEndInclusive) {
        NativeLoader.load();
        long nativeHandle = openHandleWithRange(configPath, rangeStartInclusive, rangeEndInclusive);
        if (nativeHandle == 0L) {
            throw new IllegalStateException("failed to open db with bucket range");
        }
        return wrapOpenedDb(nativeHandle);
    }

    /**
     * Open a writable DB from Java {@link Config}.
     *
     * @param config Java-side config serialized to JSON and parsed by Rust
     * @return opened DB handle
     */
    public static Db open(Config config) {
        if (config == null) {
            throw new IllegalArgumentException("config must not be null");
        }
        NativeLoader.load();
        long nativeHandle = openHandleFromJson(config.toJson());
        if (nativeHandle == 0L) {
            throw new IllegalStateException("failed to open db from config json");
        }
        return wrapOpenedDb(nativeHandle);
    }

    /** Open a writable DB from Java {@link Config} with an explicit bucket range. */
    public static Db open(Config config, int rangeStartInclusive, int rangeEndInclusive) {
        if (config == null) {
            throw new IllegalArgumentException("config must not be null");
        }
        NativeLoader.load();
        long nativeHandle =
                openHandleFromJsonWithRange(
                        config.toJson(), rangeStartInclusive, rangeEndInclusive);
        if (nativeHandle == 0L) {
            throw new IllegalStateException("failed to open db from config json with bucket range");
        }
        return wrapOpenedDb(nativeHandle);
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

    /**
     * Resume a writable DB from existing folder state.
     *
     * @param configPath db config path
     * @param dbId db id
     * @return resumed writable db
     */
    public static Db resume(String configPath, String dbId) {
        NativeLoader.load();
        long nativeHandle = resumeHandle(configPath, dbId);
        if (nativeHandle == 0L) {
            throw new IllegalStateException("failed to resume db");
        }
        return wrapOpenedDb(nativeHandle);
    }

    /** Resume a writable DB with explicit WAL recovery behavior. */
    public static Db resume(String configPath, String dbId, RecoveryMode recoveryMode) {
        if (recoveryMode == null) {
            throw new IllegalArgumentException("recoveryMode must not be null");
        }
        NativeLoader.load();
        long nativeHandle = resumeHandleWithRecoveryMode(configPath, dbId, recoveryMode.ordinal());
        if (nativeHandle == 0L) {
            throw new IllegalStateException("failed to resume db with recovery mode");
        }
        return wrapOpenedDb(nativeHandle);
    }

    /**
     * Resume a writable DB from existing folder state.
     *
     * @param config Java config
     * @param dbId db id
     * @return resumed writable db
     */
    public static Db resume(Config config, String dbId) {
        if (config == null) {
            throw new IllegalArgumentException("config must not be null");
        }
        NativeLoader.load();
        long nativeHandle = resumeHandleFromJson(config.toJson(), dbId);
        if (nativeHandle == 0L) {
            throw new IllegalStateException("failed to resume db from config json");
        }
        return wrapOpenedDb(nativeHandle);
    }

    /** Resume a writable DB with explicit WAL recovery behavior. */
    public static Db resume(Config config, String dbId, RecoveryMode recoveryMode) {
        if (config == null) {
            throw new IllegalArgumentException("config must not be null");
        }
        if (recoveryMode == null) {
            throw new IllegalArgumentException("recoveryMode must not be null");
        }
        NativeLoader.load();
        long nativeHandle =
                resumeHandleFromJsonWithRecoveryMode(config.toJson(), dbId, recoveryMode.ordinal());
        if (nativeHandle == 0L) {
            throw new IllegalStateException(
                    "failed to resume db from config json with recovery mode");
        }
        return wrapOpenedDb(nativeHandle);
    }

    /** Resume a writable DB from an exact snapshot without replaying WAL. */
    public static Db resumeFromSnapshot(String configPath, long snapshotId, String dbId) {
        NativeLoader.load();
        long nativeHandle = resumeFromSnapshotHandle(configPath, snapshotId, dbId);
        if (nativeHandle == 0L) {
            throw new IllegalStateException("failed to resume db from snapshot");
        }
        return wrapOpenedDb(nativeHandle);
    }

    /** Resume a selected snapshot with explicit WAL recovery behavior. */
    public static Db resumeFromSnapshot(
            String configPath, long snapshotId, String dbId, RecoveryMode recoveryMode) {
        if (recoveryMode == null) {
            throw new IllegalArgumentException("recoveryMode must not be null");
        }
        NativeLoader.load();
        long nativeHandle =
                resumeFromSnapshotHandleWithRecoveryMode(
                        configPath, snapshotId, dbId, recoveryMode.ordinal());
        if (nativeHandle == 0L) {
            throw new IllegalStateException("failed to resume db from snapshot with recovery mode");
        }
        return wrapOpenedDb(nativeHandle);
    }

    /** Resume a writable DB from an exact snapshot without replaying WAL. */
    public static Db resumeFromSnapshot(Config config, long snapshotId, String dbId) {
        if (config == null) {
            throw new IllegalArgumentException("config must not be null");
        }
        NativeLoader.load();
        long nativeHandle = resumeFromSnapshotHandleFromJson(config.toJson(), snapshotId, dbId);
        if (nativeHandle == 0L) {
            throw new IllegalStateException("failed to resume db from snapshot config json");
        }
        return wrapOpenedDb(nativeHandle);
    }

    /** Resume a selected snapshot with explicit WAL recovery behavior. */
    public static Db resumeFromSnapshot(
            Config config, long snapshotId, String dbId, RecoveryMode recoveryMode) {
        if (config == null) {
            throw new IllegalArgumentException("config must not be null");
        }
        if (recoveryMode == null) {
            throw new IllegalArgumentException("recoveryMode must not be null");
        }
        NativeLoader.load();
        long nativeHandle =
                resumeFromSnapshotHandleFromJsonWithRecoveryMode(
                        config.toJson(), snapshotId, dbId, recoveryMode.ordinal());
        if (nativeHandle == 0L) {
            throw new IllegalStateException(
                    "failed to resume db from snapshot config json with recovery mode");
        }
        return wrapOpenedDb(nativeHandle);
    }

    /**
     * Put one column value for a key.
     *
     * @param bucket bucket id
     * @param key logical user key
     * @param column column index
     * @param value raw bytes
     */
    public void put(int bucket, byte[] key, int column, byte[] value) {
        put(nativeHandle, bucket, key, column, value);
    }

    /** Put one column value for a key in a specific column family. */
    public void put(int bucket, byte[] key, String columnFamily, int column, byte[] value) {
        try (WriteOptions options = WriteOptions.withColumnFamily(columnFamily)) {
            putWithOptions(bucket, key, column, value, options);
        }
    }

    /** Put one column value for a key with explicit write options (native handle mode). */
    public void putWithOptions(
            int bucket, byte[] key, int column, byte[] value, WriteOptions options) {
        long writeOptionsHandle = options == null ? 0L : options.nativeHandle;
        putWithOptions(nativeHandle, bucket, key, column, value, writeOptionsHandle);
    }

    /**
     * Put one column value using caller-owned direct buffers.
     *
     * <p>Both {@code keyBuffer} and {@code valueBuffer} must be direct ByteBuffers. Only bytes in
     * range {@code [0, keyLength)} / {@code [0, valueLength)} are consumed.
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
        long writeOptionsHandle = options == null ? 0L : options.nativeHandle;
        putDirectWithOptions(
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
                writeOptionsHandle);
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

    /** Merge one column value for a key. */
    public void merge(int bucket, byte[] key, int column, byte[] value) {
        merge(nativeHandle, bucket, key, column, value);
    }

    /** Merge one column value for a key in a specific column family. */
    public void merge(int bucket, byte[] key, String columnFamily, int column, byte[] value) {
        try (WriteOptions options = WriteOptions.withColumnFamily(columnFamily)) {
            mergeWithOptions(bucket, key, column, value, options);
        }
    }

    /** Merge one column value for a key with explicit write options (native handle mode). */
    public void mergeWithOptions(
            int bucket, byte[] key, int column, byte[] value, WriteOptions options) {
        long writeOptionsHandle = options == null ? 0L : options.nativeHandle;
        mergeWithOptions(nativeHandle, bucket, key, column, value, writeOptionsHandle);
    }

    /**
     * Merge one column value using caller-owned direct buffers.
     *
     * <p>Both {@code keyBuffer} and {@code valueBuffer} must be direct ByteBuffers. Only bytes in
     * range {@code [0, keyLength)} / {@code [0, valueLength)} are consumed.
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
        long writeOptionsHandle = options == null ? 0L : options.nativeHandle;
        mergeDirectWithOptions(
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
                writeOptionsHandle);
    }

    /** Get one column by index. */
    public byte[] get(int bucket, byte[] key, int column) {
        try (ReadOptions options = ReadOptions.forColumn(column)) {
            return singleColumnOrNull(get(nativeHandle, bucket, key, options.nativeHandle));
        }
    }

    /** Get one column by index from a specific column family. */
    public byte[] get(int bucket, byte[] key, String columnFamily, int column) {
        try (ReadOptions options = ReadOptions.forColumnInFamily(columnFamily, column)) {
            return singleColumnOrNull(get(nativeHandle, bucket, key, options.nativeHandle));
        }
    }

    /** Get default selected columns for one key (same as null/default read options). */
    public byte[][] get(int bucket, byte[] key) {
        return get(nativeHandle, bucket, key, 0L);
    }

    /** Get selected columns for one key using reusable native-backed read options. */
    public byte[][] getWithOptions(int bucket, byte[] key, ReadOptions options) {
        long readOptionsHandle = options == null ? 0L : options.nativeHandle;
        return get(nativeHandle, bucket, key, readOptionsHandle);
    }

    /**
     * Read several keys in one batch from a consistent database-state snapshot.
     *
     * <p>{@code buckets} and {@code keys} must have the same length. The returned array has the
     * same length as the input; each element is {@code null} (key not found) or a {@code byte[][]}
     * of column values (identical to {@link #get(int, byte[])}).
     *
     * @param buckets bucket id for each key
     * @param keys logical user key for each entry
     * @return parallel array of results; {@code null} element means the key was not found
     */
    public byte[][][] multiGet(int[] buckets, byte[][] keys) {
        return multiGet(nativeHandle, buckets, keys, 0L);
    }

    /** Batch multi-get with explicit native-backed read options. */
    public byte[][][] multiGetWithOptions(int[] buckets, byte[][] keys, ReadOptions options) {
        long readOptionsHandle = options == null ? 0L : options.nativeHandle;
        return multiGet(nativeHandle, buckets, keys, readOptionsHandle);
    }

    /**
     * Get selected columns for one key as an encoded zero-copy direct row view.
     *
     * <p>The returned payload references either the pooled IO buffer or an overflow direct buffer.
     * Close the returned view when done so pooled buffers can be reused.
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
     * Get selected columns for one key as an encoded zero-copy direct row view via caller-owned
     * direct key buffer.
     */
    public DirectEncodedRow getDirectEncodedRowWithOptions(
            int bucket, ByteBuffer keyBuffer, ReadOptions options) {
        if (keyBuffer == null || !keyBuffer.isDirect()) {
            throw new IllegalArgumentException("keyBuffer must be a direct ByteBuffer");
        }
        return getDirectEncodedRowWithOptions(
                bucket, keyBuffer, ((Buffer) keyBuffer).limit(), options);
    }

    /** Compatibility overload that treats {@code keyBuffer[0..keyLength)} as key bytes. */
    public DirectEncodedRow getDirectEncodedRowWithOptions(
            int bucket, ByteBuffer keyBuffer, int keyLength, ReadOptions options) {
        EncodedDirectResult encoded =
                readEncodedDirectResult(bucket, keyBuffer, keyLength, options);
        return encoded == null
                ? null
                : new DirectEncodedRow(
                        encoded.buffer, encoded.address, encoded.length, encoded.releaser);
    }

    /** Get selected columns for one key as a zero-copy direct view. */
    public DirectColumns getDirectColumnsWithOptions(int bucket, byte[] key, ReadOptions options) {
        EncodedDirectResult encoded = readEncodedDirectResult(bucket, key, options);
        if (encoded == null) {
            return null;
        }
        try {
            return DirectColumns.decode(encoded.buffer, encoded.length, encoded.releaser);
        } catch (RuntimeException e) {
            encoded.releaser.run();
            throw e;
        }
    }

    /** Get selected columns for one key as a zero-copy direct view via direct key buffer. */
    public DirectColumns getDirectColumnsWithOptions(
            int bucket, ByteBuffer keyBuffer, ReadOptions options) {
        if (keyBuffer == null || !keyBuffer.isDirect()) {
            throw new IllegalArgumentException("keyBuffer must be a direct ByteBuffer");
        }
        EncodedDirectResult encoded =
                readEncodedDirectResult(bucket, keyBuffer, ((Buffer) keyBuffer).limit(), options);
        if (encoded == null) {
            return null;
        }
        try {
            return DirectColumns.decode(encoded.buffer, encoded.length, encoded.releaser);
        } catch (RuntimeException e) {
            encoded.releaser.run();
            throw e;
        }
    }

    /** Compatibility overload that treats {@code keyBuffer[0..keyLength)} as key bytes. */
    public DirectColumns getDirectColumnsWithOptions(
            int bucket, ByteBuffer keyBuffer, int keyLength, ReadOptions options) {
        EncodedDirectResult encoded =
                readEncodedDirectResult(bucket, keyBuffer, keyLength, options);
        if (encoded == null) {
            return null;
        }
        try {
            return DirectColumns.decode(encoded.buffer, encoded.length, encoded.releaser);
        } catch (RuntimeException e) {
            encoded.releaser.run();
            throw e;
        }
    }

    /** Get one key via pooled direct IO and return one direct buffer per selected column. */
    public ByteBuffer[] getDirectWithOptions(int bucket, byte[] key, ReadOptions options) {
        EncodedDirectResult encoded = readEncodedDirectResult(bucket, key, options);
        if (encoded == null) {
            return null;
        }
        try {
            synchronized (encoded.buffer) {
                return DirectIoUtils.decodeDirectColumnsCopy(encoded.address, encoded.length);
            }
        } finally {
            encoded.releaser.run();
        }
    }

    /**
     * Get one key via caller-owned direct key buffer and return direct buffers per column.
     *
     * <p>Key bytes are read from {@code keyBuffer[0..keyBuffer.limit())}.
     */
    public ByteBuffer[] getDirectWithOptions(
            int bucket, ByteBuffer keyBuffer, ReadOptions options) {
        if (keyBuffer == null || !keyBuffer.isDirect()) {
            throw new IllegalArgumentException("keyBuffer must be a direct ByteBuffer");
        }
        return getDirectWithOptions(bucket, keyBuffer, ((Buffer) keyBuffer).limit(), options);
    }

    /** Compatibility overload that treats {@code keyBuffer[0..keyLength)} as key bytes. */
    public ByteBuffer[] getDirectWithOptions(
            int bucket, ByteBuffer keyBuffer, int keyLength, ReadOptions options) {
        EncodedDirectResult encoded =
                readEncodedDirectResult(bucket, keyBuffer, keyLength, options);
        if (encoded == null) {
            return null;
        }
        try {
            synchronized (encoded.buffer) {
                return DirectIoUtils.decodeDirectColumnsCopy(encoded.address, encoded.length);
            }
        } finally {
            encoded.releaser.run();
        }
    }

    /**
     * Read one key and return an encoded payload buffer.
     *
     * <p>{@code ioBuffer} must be a direct ByteBuffer. Key bytes are read from {@code
     * ioBuffer[0..keyLength)}.
     *
     * <p>JNI returns only encoded length. If payload fits in {@code ioBuffer}, this method returns
     * a view of {@code ioBuffer}. Otherwise this method takes ownership of JNI's overflow buffer,
     * so subsequent reads do not overwrite the returned payload. The returned view always has
     * position 0 and limit set to payload length.
     *
     * @return payload buffer, or null if key is not found
     */
    public ByteBuffer getEncodedDirectWithOptions(
            int bucket, ByteBuffer ioBuffer, int keyLength, ReadOptions options) {
        if (ioBuffer == null || !ioBuffer.isDirect()) {
            throw new IllegalArgumentException("ioBuffer must be a direct ByteBuffer");
        }
        if (keyLength < 0 || keyLength > ioBuffer.capacity()) {
            throw new IllegalArgumentException("keyLength out of range: " + keyLength);
        }
        long readOptionsHandle = options == null ? 0L : options.nativeHandle;
        int encodedLength =
                getEncodedDirectWithOptions(
                        nativeHandle,
                        bucket,
                        ioBuffer,
                        DirectIoUtils.directAddress(ioBuffer),
                        ioBuffer.capacity(),
                        keyLength,
                        readOptionsHandle);
        if (encodedLength == 0) {
            return null;
        }
        ByteBuffer encoded =
                DirectIoUtils.resolveEncodedBuffer(
                        ioBuffer, encodedLength, Db::takeOwnedOverflowNative);
        int length = Math.abs(encodedLength);
        ByteBuffer view = encoded.duplicate();
        ((Buffer) view).clear();
        ((Buffer) view).limit(length);
        return view;
    }

    /**
     * Read several keys in one batch via direct-buffer I/O.
     *
     * <p>Keys must be packed into {@code ioBuffer} in the format: {@code i32 num_keys}, then per
     * key: {@code i32 bucket}, {@code i32 key_length}, {@code key_bytes}. Use {@link
     * #packMultiGetKeys(int[], byte[][])} to build this layout.
     *
     * <p>The result payload (written to {@code ioBuffer} or the cached overflow buffer) has the
     * same conventions as {@link #getEncodedDirectWithOptions}: positive return = payload in {@code
     * ioBuffer}, negative = payload in overflow buffer (retrieve via {@link
     * #getLastDirectOverflowBuffer()}). Unlike single-get, the payload is always non-empty: even
     * when every key is absent it still carries {@code i32 num_keys} followed by a zero row length
     * per key, so the return value is never 0.
     *
     * <p>Result payload format: {@code i32 num_keys}, then per key: {@code i32 row_payload_length}
     * (0 = not found) followed by the row payload (same encoding as single-get: {@code i32
     * col_count}, per column: {@code u8 present} + [{@code i32 len} + bytes]).
     *
     * @return encoded length (positive = in ioBuffer, negative = in overflow)
     */
    public int multiGetEncodedDirectWithOptions(ByteBuffer ioBuffer, ReadOptions options) {
        if (ioBuffer == null || !ioBuffer.isDirect()) {
            throw new IllegalArgumentException("ioBuffer must be a direct ByteBuffer");
        }
        long readOptionsHandle = options == null ? 0L : options.nativeHandle;
        return multiGetEncodedDirectWithOptions(
                nativeHandle,
                ioBuffer,
                DirectIoUtils.directAddress(ioBuffer),
                ioBuffer.capacity(),
                readOptionsHandle);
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

    /**
     * Packs bucket/key pairs into a direct ByteBuffer for {@link
     * #multiGetEncodedDirectWithOptions}.
     *
     * <p>Layout: {@code i32 num_keys}, then per key: {@code i32 bucket}, {@code i32 key_length},
     * {@code key_bytes}.
     *
     * @param buckets bucket id for each key
     * @param keys logical user key for each entry
     * @return a direct ByteBuffer containing the packed keys
     */
    public static ByteBuffer packMultiGetKeys(int[] buckets, byte[][] keys) {
        if (buckets == null || keys == null) {
            throw new IllegalArgumentException("buckets and keys must not be null");
        }
        if (buckets.length != keys.length) {
            throw new IllegalArgumentException(
                    "buckets length " + buckets.length + " != keys length " + keys.length);
        }
        int totalSize = 4; // num_keys
        for (byte[] key : keys) {
            totalSize += 8; // bucket + key_length
            totalSize += key.length;
        }
        ByteBuffer buf = ByteBuffer.allocateDirect(totalSize);
        buf.putInt(buckets.length);
        for (int i = 0; i < buckets.length; i++) {
            buf.putInt(buckets[i]);
            buf.putInt(keys[i].length);
            buf.put(keys[i]);
        }
        ((Buffer) buf).clear();
        return buf;
    }

    /**
     * Open a high-throughput native scan cursor within [startKeyInclusive, endKeyExclusive).
     *
     * <p>Passing {@code null} for either bound leaves that side open.
     */
    public ScanCursor scan(int bucket, byte[] startKeyInclusive, byte[] endKeyExclusive) {
        return scanWithOptions(bucket, startKeyInclusive, endKeyExclusive, null);
    }

    /**
     * Open a high-throughput native scan cursor in a specific column family.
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
     * Open a high-throughput native scan cursor with explicit options handle mode.
     *
     * <p>Passing {@code null} for either bound leaves that side open.
     */
    public ScanCursor scanWithOptions(
            int bucket, byte[] startKeyInclusive, byte[] endKeyExclusive, ScanOptions options) {
        long scanOptionsHandle = options == null ? 0L : options.nativeHandle;
        long handle =
                openScanCursor(
                        nativeHandle,
                        bucket,
                        startKeyInclusive,
                        endKeyExclusive,
                        scanOptionsHandle);
        if (handle == 0L) {
            throw new IllegalStateException("failed to open scan cursor");
        }
        return new ScanCursor(handle);
    }

    /**
     * Open a direct scan cursor with caller-owned direct range buffers.
     *
     * <p>The direct cursor reuses one pooled direct buffer and exposes zero-copy entry views.
     * Passing {@code null} for either bound leaves that side open; when absent, the matching length
     * must be {@code 0}.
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
        long scanOptionsHandle = options == null ? 0L : options.nativeHandle;
        long handle =
                openDirectScanCursor(
                        nativeHandle,
                        bucket,
                        startKeyInclusive,
                        directAddressOrMissing(startKeyInclusive),
                        startKeyLength,
                        endKeyExclusive,
                        directAddressOrMissing(endKeyExclusive),
                        endKeyLength,
                        scanOptionsHandle);
        if (handle == 0L) {
            throw new IllegalStateException("failed to open direct scan cursor");
        }
        return new DirectScanCursor(handle, directBufferPool);
    }

    /**
     * Open a direct scan cursor with heap key bounds and explicit options.
     *
     * <p>The cursor still exposes zero-copy rows through its pooled direct output buffer. Passing
     * {@code null} for either bound leaves that side open.
     */
    public DirectScanCursor scanDirectWithOptions(
            int bucket, byte[] startKeyInclusive, byte[] endKeyExclusive, ScanOptions options) {
        long scanOptionsHandle = options == null ? 0L : options.nativeHandle;
        long handle =
                openScanCursor(
                        nativeHandle,
                        bucket,
                        startKeyInclusive,
                        endKeyExclusive,
                        scanOptionsHandle);
        if (handle == 0L) {
            throw new IllegalStateException("failed to open direct scan cursor");
        }
        return new DirectScanCursor(handle, directBufferPool);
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
        long readOptionsHandle = options == null ? 0L : options.nativeHandle;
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
                            readOptionsHandle);
            if (encodedLength == 0) {
                return null;
            }
            ByteBuffer resultBuffer =
                    DirectIoUtils.resolveEncodedBuffer(
                            ioBuffer, encodedLength, Db::takeOwnedOverflowNative);
            if (resultBuffer != pooled) ownedResult = resultBuffer;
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
        long readOptionsHandle = options == null ? 0L : options.nativeHandle;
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
                            readOptionsHandle);
            if (encodedLength == 0) {
                return null;
            }
            ByteBuffer resultBuffer =
                    DirectIoUtils.resolveEncodedBuffer(
                            ioBuffer, encodedLength, Db::takeOwnedOverflowNative);
            if (resultBuffer != pooled) ownedResult = resultBuffer;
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

    // Transfers one lease to one result. The result's close guard (or the copying caller's
    // finally block) releases it exactly once, so the releaser needs no second atomic guard.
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
     * Delete one column value for a key.
     *
     * @param bucket bucket id
     * @param key logical user key
     * @param column column index
     */
    public void delete(int bucket, byte[] key, int column) {
        delete(nativeHandle, bucket, key, column);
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
                options == null ? 0L : options.nativeHandle);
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
                options == null ? 0L : options.nativeHandle);
    }

    /** Delete one column value for a key with explicit write options (native handle mode). */
    public void deleteWithOptions(int bucket, byte[] key, int column, WriteOptions options) {
        long writeOptionsHandle = options == null ? 0L : options.nativeHandle;
        deleteWithOptions(nativeHandle, bucket, key, column, writeOptionsHandle);
    }

    /** Delete one column value for a key in a specific column family. */
    public void delete(int bucket, byte[] key, String columnFamily, int column) {
        try (WriteOptions options = WriteOptions.withColumnFamily(columnFamily)) {
            deleteWithOptions(bucket, key, column, options);
        }
    }

    /** Set manual time provider seconds (only effective when config uses manual time provider). */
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
     * Switch this active handle to an exact historical snapshot.
     *
     * <p>The call must not overlap reads or writes on this handle. It does not create a snapshot;
     * after a restart, use {@link #resumeFromSnapshot(Config, long, String)} again to select the
     * historical snapshot until a later snapshot has been published.
     */
    public void switchToSnapshot(long snapshotId) {
        switchToSnapshot(nativeHandle, snapshotId);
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

    /**
     * Return DB runtime id.
     *
     * @return unique db id string
     */
    public String id() {
        return id(nativeHandle);
    }

    /** Returns an immutable snapshot of the native Cobble metrics for this DB. */
    public List<MetricSample> metrics() {
        return parseMetricSamples(metricsJson(nativeHandle));
    }

    /**
     * Return current time in seconds from the DB's time provider.
     *
     * @return current epoch seconds (u32 range)
     */
    public int nowSeconds() {
        return nowSeconds(nativeHandle);
    }

    /** Trigger snapshot creation asynchronously and return a future of shard snapshot payload. */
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
    public ExportSnapshotHandle exportSnapshot(
            long snapshotId, Config.VolumeDescriptor destination) {
        return ExportSnapshotHandle.start(nativeHandle, snapshotId, destination, false);
    }

    /**
     * Capture current state as a standalone full snapshot without publishing an online snapshot.
     */
    public ExportSnapshotHandle snapshotTo(Config.VolumeDescriptor destination) {
        return ExportSnapshotHandle.startSnapshotTo(nativeHandle, destination, false);
    }

    /**
     * Trigger snapshot creation and block until snapshot manifest is materialized.
     *
     * @return shard snapshot payload
     */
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

    /**
     * Expire a snapshot and release related references.
     *
     * @param snapshotId target snapshot id
     * @return true if expired in this call
     */
    public boolean expireSnapshot(long snapshotId) {
        return expireSnapshot(nativeHandle, snapshotId);
    }

    /**
     * Retain a snapshot to avoid auto-expiration.
     *
     * @param snapshotId snapshot id
     * @return true if retain succeeded
     */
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

    /** Return the current schema snapshot. */
    public Schema currentSchema() {
        return Schema.fromJson(currentSchemaJson(nativeHandle));
    }

    /** Start a schema update transaction. Commit with {@link SchemaBuilder#commit()}. */
    public SchemaBuilder updateSchema() {
        long builderHandle = createSchemaBuilder(nativeHandle);
        if (builderHandle == 0L) {
            throw new IllegalStateException("failed to create schema builder");
        }
        return new SchemaBuilder(builderHandle);
    }

    /**
     * Build one {@link ShardSnapshot} from a DB snapshot id.
     *
     * <p>The returned object is pure Java data (no native handle) and can be passed to {@link
     * DbCoordinator#materializeGlobalSnapshot(int, long, java.util.List)}.
     *
     * @param snapshotId local db snapshot id
     * @return shard snapshot input payload
     */
    public ShardSnapshot getShardSnapshot(long snapshotId) {
        return ShardSnapshot.fromJson(getShardSnapshotJson(nativeHandle, snapshotId));
    }

    @Override
    protected native void disposeInternal(long nativeHandle);

    private static native long openHandle(String configPath);

    private static native long openHandleWithRange(
            String configPath, int rangeStartInclusive, int rangeEndInclusive);

    private static native int[] directBufferPoolConfig(long nativeHandle);

    private static native long openHandleFromJson(String configJson);

    private static native long openHandleFromJsonWithRange(
            String configJson, int rangeStartInclusive, int rangeEndInclusive);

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

    private static native void put(
            long nativeHandle, int bucket, byte[] key, int column, byte[] value);

    private static native void putWithOptions(
            long nativeHandle,
            int bucket,
            byte[] key,
            int column,
            byte[] value,
            long writeOptionsHandle);

    private static native void putDirectWithOptions(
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

    private static native void merge(
            long nativeHandle, int bucket, byte[] key, int column, byte[] value);

    private static native void mergeWithOptions(
            long nativeHandle,
            int bucket,
            byte[] key,
            int column,
            byte[] value,
            long writeOptionsHandle);

    private static native void mergeDirectWithOptions(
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

    private static native byte[][] get(
            long nativeHandle, int bucket, byte[] key, long readOptionsHandle);

    private static native byte[][][] multiGet(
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

    static native ByteBuffer getLastDirectOverflowBuffer();

    static native ByteBuffer takeOwnedOverflowNative();

    private static byte[] singleColumnOrNull(byte[][] columns) {
        if (columns == null) {
            return null;
        }
        if (columns.length != 1) {
            throw new IllegalStateException(
                    "expected exactly one selected column, got " + columns.length);
        }
        return columns[0];
    }

    private static native long openScanCursor(
            long nativeHandle,
            int bucket,
            byte[] startKeyInclusive,
            byte[] endKeyExclusive,
            long scanOptionsHandle);

    private static native long openDirectScanCursor(
            long nativeHandle,
            int bucket,
            ByteBuffer startKeyOwner,
            long startKeyAddress,
            int startKeyLength,
            ByteBuffer endKeyOwner,
            long endKeyAddress,
            int endKeyLength,
            long scanOptionsHandle);

    private static native void delete(long nativeHandle, int bucket, byte[] key, int column);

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

    private static native void setTime(long nativeHandle, int nextSeconds);

    private static native void switchMemtableType(
            long nativeHandle, String memtableType, boolean flushCurrent);

    private static native void reconfigureMemoryNative(
            long handle, long blockCacheSizeBytes, int memtableBufferCount);

    private static native MemoryUsage memoryUsageNative(long handle);

    private static native void switchToSnapshot(long nativeHandle, long snapshotId);

    private static native String id(long nativeHandle);

    private static native String metricsJson(long nativeHandle);

    private static native int nowSeconds(long nativeHandle);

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

    static native String currentSchemaJson(long nativeHandle);

    static native long createSchemaBuilder(long nativeHandle);
}
