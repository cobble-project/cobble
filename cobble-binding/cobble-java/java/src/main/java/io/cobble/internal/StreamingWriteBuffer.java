package io.cobble.internal;

import java.io.DataOutputStream;
import java.io.IOException;
import java.util.Arrays;
import java.util.function.Consumer;

/** Shared staging and flush state for streaming byte-column writes. */
public abstract class StreamingWriteBuffer implements AutoCloseable {
    private final Consumer<Entries> writer;
    private final Entries entries = new Entries();
    private final int flushThresholdBytes;
    private final DirectChunkedOutputStream chunks;
    private final DataOutputStream output;

    private int[] keyLengths = new int[16];
    private int[] valueLengths = new int[16];
    private int entryCount;
    private int fieldStart;
    private boolean writingValue;
    private boolean closed;

    protected StreamingWriteBuffer(int bufferSizeBytes, Consumer<Entries> writer) {
        this.writer = writer;
        this.flushThresholdBytes = bufferSizeBytes;
        this.chunks =
                new DirectChunkedOutputStream(
                        Math.min(bufferSizeBytes, DirectChunkedOutputStream.MAX_CHUNK_SIZE_BYTES));
        this.output = new DataOutputStream(chunks);
    }

    /** Returns the stream used for the current key or value. Do not close this stream directly. */
    public final DataOutputStream output() {
        ensureOpen();
        return output;
    }

    /** Marks the current key complete and switches the stream to its value. */
    public final void finishKey() {
        ensureOpen();
        if (writingValue) {
            throw new IllegalStateException("the current key is already complete");
        }
        ensureEntryCapacity(entryCount + 1);
        keyLengths[entryCount] = chunks.size() - fieldStart;
        fieldStart = chunks.size();
        writingValue = true;
    }

    /** Marks the current value complete and automatically flushes a full batch. */
    public final void finishElement() {
        ensureOpen();
        if (!writingValue) {
            throw new IllegalStateException("finishKey() must be called before finishElement()");
        }
        valueLengths[entryCount] = chunks.size() - fieldStart;
        entryCount++;
        fieldStart = chunks.size();
        writingValue = false;
        if (chunks.size() >= flushThresholdBytes) {
            flush();
        }
    }

    /** Writes all completed entries and retains reusable buffers for the next batch. */
    public final void flush() {
        ensureOpen();
        ensureAtEntryBoundary();
        if (entryCount == 0) {
            return;
        }
        try {
            writer.accept(entries);
        } finally {
            // A native failure can leave a prefix applied. Never replay merges on close.
            clear();
        }
    }

    /** Discards entries that have not yet been submitted. */
    public final void clear() {
        ensureOpen();
        chunks.reset();
        entryCount = 0;
        fieldStart = 0;
        writingValue = false;
    }

    @Override
    public final void close() throws IOException {
        if (closed) {
            return;
        }
        try {
            flush();
        } catch (RuntimeException error) {
            throw new IOException("Failed to close streaming write batch", error);
        } finally {
            closed = true;
        }
    }

    /** The completed entries and the buffers that keep them alive during a write. */
    public final class Entries {
        private Entries() {}

        public DirectChunkedOutputStream chunks() {
            return chunks;
        }

        public int[] keyLengths() {
            return keyLengths;
        }

        public int[] valueLengths() {
            return valueLengths;
        }

        public int entryCount() {
            return entryCount;
        }
    }

    private void ensureEntryCapacity(int required) {
        if (required <= keyLengths.length) {
            return;
        }
        int next = Math.max(required, keyLengths.length << 1);
        keyLengths = Arrays.copyOf(keyLengths, next);
        valueLengths = Arrays.copyOf(valueLengths, next);
    }

    private void ensureAtEntryBoundary() {
        if (writingValue || chunks.size() != fieldStart) {
            throw new IllegalStateException("the current streaming write entry is incomplete");
        }
    }

    private void ensureOpen() {
        if (closed) {
            throw new IllegalStateException("streaming write batch is closed");
        }
    }
}
