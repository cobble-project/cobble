package io.cobble;

/** A sample of the backing DB's cache and write buffers, not total process memory. */
public final class MemoryUsage {
    private final long blockCacheSizeBytes;
    private final long blockCacheUsedBytes;
    private final int memtableBufferCount;
    private final long memtableBudgetBytes;
    private final long memtableUsedBytes;

    MemoryUsage(
            long blockCacheSizeBytes,
            long blockCacheUsedBytes,
            int memtableBufferCount,
            long memtableBudgetBytes,
            long memtableUsedBytes) {
        this.blockCacheSizeBytes = blockCacheSizeBytes;
        this.blockCacheUsedBytes = blockCacheUsedBytes;
        this.memtableBufferCount = memtableBufferCount;
        this.memtableBudgetBytes = memtableBudgetBytes;
        this.memtableUsedBytes = memtableUsedBytes;
    }

    /** Target capacity of the in-memory block cache. Zero disables caching. */
    public long blockCacheSizeBytes() {
        return blockCacheSizeBytes;
    }

    /** Weight of resident blocks in the memory tier. */
    public long blockCacheUsedBytes() {
        return blockCacheUsedBytes;
    }

    /** Target number of fixed-size memtable buffers. */
    public int memtableBufferCount() {
        return memtableBufferCount;
    }

    public long memtableBudgetBytes() {
        return memtableBudgetBytes;
    }

    /** Reserved buffer capacity, which may exceed the target while a flush is in progress. */
    public long memtableUsedBytes() {
        return memtableUsedBytes;
    }
}
