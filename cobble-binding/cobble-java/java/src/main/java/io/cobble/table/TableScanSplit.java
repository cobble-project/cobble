package io.cobble.table;

import io.cobble.Config;
import io.cobble.DirectScanCursor;
import io.cobble.NativeLoader;
import io.cobble.NativeObject;
import io.cobble.ScanCursor;
import io.cobble.ScanSplit;
import io.cobble.ShardSnapshot;

import com.google.gson.JsonObject;
import com.google.gson.JsonParser;

import java.io.Serializable;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;

/**
 * Serializable scan assignment for one fixed shard snapshot.
 *
 * <p>Use {@link #open(Config)} for format-independent projected reads. The encoded and direct
 * scanner methods are specific to native Cobble tables.
 */
public class TableScanSplit implements Serializable {
    private static final long serialVersionUID = 1L;

    private final String splitJson;
    private final TableSchema schema;
    private final int totalBuckets;
    private final String formatId;
    private final String columnFamily;
    private final ShardSnapshot shardSnapshot;
    private final String metadataJson;
    private final TableScanReadContext readContext;

    TableScanSplit(String splitJson, TableScanReadContext readContext) {
        if (splitJson == null || splitJson.trim().isEmpty()) {
            throw new IllegalArgumentException("splitJson must not be empty");
        }
        this.splitJson = splitJson;
        JsonObject value = JsonParser.parseString(splitJson).getAsJsonObject();
        this.formatId = TableMetadata.FORMAT;
        this.columnFamily = value.get("name").getAsString();
        this.shardSnapshot =
                ShardSnapshot.fromJson(value.getAsJsonObject("split").get("shard").toString());
        this.metadataJson = value.get("metadata").toString();
        this.readContext = Objects.requireNonNull(readContext, "readContext");
        JsonObject metadata = value.getAsJsonObject("metadata");
        this.schema = TableSchema.fromJson(metadata.getAsJsonObject("schema").toString());
        this.totalBuckets = value.get("total_buckets").getAsInt();
        if (totalBuckets < 1 || totalBuckets > 65536) {
            throw new IllegalArgumentException("split total_buckets must be in range 1..=65536");
        }
    }

    /** Creates a plugin assignment retaining the exact metadata of its fixed shard. */
    protected TableScanSplit(
            String formatId,
            String columnFamily,
            ShardSnapshot shardSnapshot,
            String metadataJson) {
        this.splitJson = null;
        this.formatId = requireText(formatId, "formatId");
        this.columnFamily = requireText(columnFamily, "columnFamily");
        this.shardSnapshot = Objects.requireNonNull(shardSnapshot, "shardSnapshot").copy();
        this.metadataJson = requireText(metadataJson, "metadataJson");
        this.readContext = null;
        this.schema = null;
        this.totalBuckets = 0;
    }

    private TableScanSplit(TableScanSplit assignment, TableScanReadContext readContext) {
        this.splitJson = assignment.splitJson;
        this.schema = assignment.schema;
        this.totalBuckets = assignment.totalBuckets;
        this.formatId = assignment.formatId;
        this.columnFamily = assignment.columnFamily;
        this.shardSnapshot = assignment.shardSnapshot;
        this.metadataJson = assignment.metadataJson;
        this.readContext = Objects.requireNonNull(readContext, "readContext");
    }

    TableScanSplit withReadContext(TableScanReadContext context) {
        return readContext == context ? this : new TableScanSplit(this, context);
    }

    /** Logical fields returned by this split, in selected output order. */
    public TableReadSchema readSchema() {
        return requireReadContext().projection.schema;
    }

    /** Opens this standalone assignment using the format plugin installed in the worker JVM. */
    public TableReadProvider<List<Value>, ?> open(Config config) {
        return requireReadContext().open(Objects.requireNonNull(config, "config"), this);
    }

    private TableScanReadContext requireReadContext() {
        if (readContext == null)
            throw new IllegalStateException("split has no captured read context");
        return readContext;
    }

    NativeTableScanProjection nativeProjection() {
        requireNative();
        return requireReadContext().nativeProjection;
    }

    public final String formatId() {
        return formatId;
    }

    public final String columnFamily() {
        return columnFamily;
    }

    public final ShardSnapshot shardSnapshot() {
        return shardSnapshot.copy();
    }

    public final String metadataJson() {
        return metadataJson;
    }

    boolean sameNativeAssignment(TableScanSplit other) {
        return splitJson != null && splitJson.equals(other.splitJson);
    }

    static final class Partition {
        final TableScanSplit before;
        final TableScanSplit after;

        Partition(TableScanSplit before, TableScanSplit after) {
            this.before = before;
            this.after = after;
        }
    }

    Partition partitionAfter(int bucket, byte[] encodedKeyInclusive) {
        requireNative();
        JsonObject envelope = JsonParser.parseString(splitJson).getAsJsonObject();
        ScanSplit physical = ScanSplit.fromJson(envelope.get("split").toString());
        if ((physical.startBucket == null) != (physical.startKeyExclusive == null)
                || (physical.endBucket == null) != (physical.endKeyInclusive == null)) {
            throw new IllegalArgumentException("parent split has an incomplete bucket/key bound");
        }
        if (encodedKeyInclusive == null || encodedKeyInclusive.length == 0 || bucket < 0) {
            throw new IllegalArgumentException("split boundary requires a bucket and encoded key");
        }
        if ((physical.startBucket != null
                        && compareBoundary(
                                        bucket,
                                        encodedKeyInclusive,
                                        physical.startBucket,
                                        physical.startKeyExclusive)
                                < 0)
                || (physical.endBucket != null
                        && compareBoundary(
                                        bucket,
                                        encodedKeyInclusive,
                                        physical.endBucket,
                                        physical.endKeyInclusive)
                                > 0)) {
            throw new IllegalArgumentException("split boundary is outside its parent assignment");
        }
        ScanSplit.Partition partition = physical.splitAfter(bucket, encodedKeyInclusive);
        return new Partition(
                withPhysicalSplit(envelope, partition.before),
                withPhysicalSplit(envelope, partition.after));
    }

    private static int compareBoundary(
            int leftBucket, byte[] leftKey, int rightBucket, byte[] rightKey) {
        int bucketOrder = Integer.compare(leftBucket, rightBucket);
        if (bucketOrder != 0) return bucketOrder;
        int commonLength = Math.min(leftKey.length, rightKey.length);
        for (int index = 0; index < commonLength; index++) {
            int byteOrder = Integer.compare(leftKey[index] & 0xff, rightKey[index] & 0xff);
            if (byteOrder != 0) return byteOrder;
        }
        return Integer.compare(leftKey.length, rightKey.length);
    }

    private TableScanSplit withPhysicalSplit(JsonObject envelope, ScanSplit physicalSplit) {
        JsonObject copy = envelope.deepCopy();
        copy.add("split", JsonParser.parseString(physicalSplit.toJson()));
        return new TableScanSplit(copy.toString(), readContext);
    }

    static String requireText(String value, String name) {
        if (value == null || value.trim().isEmpty()) {
            throw new IllegalArgumentException(name + " must not be empty");
        }
        return value;
    }

    private void requireNative() {
        if (splitJson == null) {
            throw new UnsupportedOperationException(
                    "format '" + formatId + "' has no native encoded scanner; use open()");
        }
    }

    /** Schema pinned into this fixed scan assignment. */
    public TableSchema schema() {
        requireNative();
        return schema;
    }

    /** Total bucket count pinned into this fixed scan assignment. */
    public int totalBuckets() {
        requireNative();
        return totalBuckets;
    }

    /**
     * Open an encoded scan cursor for selected semantic fields.
     *
     * <p>The cursor returns the encoded primary key and only the physical value columns needed by
     * non-key {@code fieldNames}, in requested order. Key fields are always encoded in {@link
     * ScanCursor.Entry#key}; a key-only projection retains physical column zero for row existence
     * and callers should ignore {@link ScanCursor.Entry#columns}. Built-in persisted table schema
     * transforms are applied before rows are returned.
     */
    public ScanCursor openScanner(Config config, List<String> fieldNames, int readAheadBytes) {
        return (ScanCursor) openScanner(config, fieldNames, readAheadBytes, false, 0L);
    }

    /**
     * Open a direct encoded scan cursor for selected semantic fields.
     *
     * <p>The projected columns and row-existence semantics match {@link #openScanner(Config, List,
     * int)}, while entry buffers are exposed by {@link DirectScanCursor} rather than copied into
     * byte arrays.
     */
    public DirectScanCursor openDirectScanner(
            Config config, List<String> fieldNames, int readAheadBytes) {
        return (DirectScanCursor) openScanner(config, fieldNames, readAheadBytes, true, 0L);
    }

    // A catalogHandle of 0L means a standalone scan using the supplied config directly.
    // CatalogTable.openScan passes a live handle so native code can scope storage to the table.
    private NativeObject openScanner(
            Config config,
            List<String> fieldNames,
            int readAheadBytes,
            boolean direct,
            long catalogHandle) {
        requireNative();
        if (config == null) {
            throw new IllegalArgumentException("config must not be null");
        }
        if (fieldNames == null || fieldNames.isEmpty()) {
            throw new IllegalArgumentException("fieldNames must not be empty");
        }
        if (readAheadBytes < 0) {
            throw new IllegalArgumentException("readAheadBytes must be >= 0");
        }
        String[] names = fieldNames.toArray(new String[0]);
        Set<String> seen = new HashSet<String>();
        Set<String> schemaFields = new HashSet<String>();
        for (DataField field : schema.fields()) schemaFields.add(field.name());
        for (String name : names) {
            if (name == null || name.trim().isEmpty()) {
                throw new IllegalArgumentException("fieldNames must not contain empty names");
            }
            if (!seen.add(name)) {
                throw new IllegalArgumentException("fieldNames must not contain duplicate names");
            }
            if (!schemaFields.contains(name)) {
                throw new IllegalArgumentException("fieldNames contains no table field: " + name);
            }
        }
        NativeLoader.load();
        NativeObject cursor =
                openSplitScannerNative(
                        catalogHandle, config.toJson(), splitJson, names, readAheadBytes, direct);
        if (cursor == null) {
            throw new IllegalStateException("failed to open table scan cursor");
        }
        return cursor;
    }

    /**
     * Open a typed scan using this split's captured projection and fixed source schema.
     *
     * <p>Decodes directly from a reusable native I/O buffer without intermediate byte arrays.
     * Returned rows own their data and remain valid after the cursor advances or closes.
     *
     * <p>{@link #openScanner(Config, List, int)} remains an independent raw column-selection path.
     */
    public TableScanCursor openTypedScanner(Config config, int readAheadBytes) {
        return openTypedScanner(config, readAheadBytes, 0L);
    }

    TableScanCursor openTypedScanner(Config config, int readAheadBytes, long catalogHandle) {
        NativeTableScanProjection projection = nativeProjection();
        DirectScanCursor cursor =
                (DirectScanCursor)
                        openScanner(
                                config, projection.fieldNames, readAheadBytes, true, catalogHandle);
        return new TableScanCursor(cursor, cursor, projection::decode);
    }

    private static native NativeObject openSplitScannerNative(
            long catalogHandle,
            String configJson,
            String splitJson,
            String[] fieldNames,
            int readAheadBytes,
            boolean direct);
}
