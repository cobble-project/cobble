package io.cobble.internal;

import io.cobble.DirectIoUtils;

import java.io.DataOutputStream;
import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.function.ToIntFunction;

/** Shared staging and buffer ownership for streaming lookups. */
public abstract class StreamingLookupBuffer implements AutoCloseable {
    private final ToIntFunction<Keys> reader;
    private final Keys keys = new Keys();
    private final DirectChunkedOutputStream chunks;
    private final DataOutputStream keyOutput;
    private ByteBuffer resultBuffer;

    private int[] buckets = new int[16];
    private int[] keyLengths = new int[16];
    private int keyCount;
    private int keyStart;
    private boolean resultOpen;
    private boolean closed;

    protected StreamingLookupBuffer(int bufferSizeBytes, ToIntFunction<Keys> reader) {
        this.reader = reader;
        this.chunks =
                new DirectChunkedOutputStream(
                        Math.min(bufferSizeBytes, DirectChunkedOutputStream.MAX_CHUNK_SIZE_BYTES));
        this.keyOutput = new DataOutputStream(chunks);
        this.resultBuffer = ByteBuffer.allocateDirect(bufferSizeBytes);
    }

    /** Returns the stream used to serialize the current key. Do not close it directly. */
    public final DataOutputStream keyOutput() {
        ensureWritable();
        return keyOutput;
    }

    /** Marks the current key complete and associates it with a Cobble bucket. */
    public final void finishKey(int bucket) {
        ensureWritable();
        if (bucket < 0 || bucket > 0xffff) {
            throw new IllegalArgumentException("bucket out of range: " + bucket);
        }
        ensureKeyCapacity(keyCount + 1);
        buckets[keyCount] = bucket;
        keyLengths[keyCount] = chunks.size() - keyStart;
        keyCount++;
        keyStart = chunks.size();
    }

    protected final int lookupEncoded() {
        ensureWritable();
        if (chunks.size() != keyStart) {
            throw new IllegalStateException("the current streaming lookup key is incomplete");
        }
        if (keyCount == 0) {
            throw new IllegalStateException("streaming multi-get contains no keys");
        }
        int encodedLength = reader.applyAsInt(keys);
        if (encodedLength < 0) {
            // The first read already produced the result. Keep its larger buffer for later batches.
            ByteBuffer overflow =
                    DirectIoUtils.resolveOwnedOverflowBuffer(resultBuffer, encodedLength);
            DirectIoUtils.returnOverflowBuffer(resultBuffer);
            resultBuffer = overflow;
            encodedLength = Math.negateExact(encodedLength);
        }
        return encodedLength;
    }

    void startResult() {
        chunks.reset();
        keyCount = 0;
        keyStart = 0;
        resultOpen = true;
    }

    /** Discards lookup keys that have not been executed. */
    public final void clear() {
        ensureWritable();
        chunks.reset();
        keyCount = 0;
        keyStart = 0;
    }

    @Override
    public final void close() {
        if (resultOpen) {
            throw new IllegalStateException("close the streaming multi-get result first");
        }
        if (!closed) {
            closed = true;
            DirectIoUtils.returnOverflowBuffer(resultBuffer);
            resultBuffer = null;
        }
    }

    void releaseResult() {
        resultOpen = false;
    }

    ByteBuffer resultBuffer() {
        return resultBuffer;
    }

    int keyCount() {
        return keyCount;
    }

    /** The request keys and the output buffer for a lookup. */
    public final class Keys {
        private Keys() {}

        public DirectChunkedOutputStream chunks() {
            return chunks;
        }

        public int[] buckets() {
            return buckets;
        }

        public int[] keyLengths() {
            return keyLengths;
        }

        public int keyCount() {
            return keyCount;
        }

        public ByteBuffer resultBuffer() {
            return resultBuffer;
        }
    }

    private void ensureKeyCapacity(int required) {
        if (required <= buckets.length) {
            return;
        }
        int next = Math.max(required, buckets.length << 1);
        buckets = Arrays.copyOf(buckets, next);
        keyLengths = Arrays.copyOf(keyLengths, next);
    }

    private void ensureWritable() {
        if (closed) {
            throw new IllegalStateException("streaming multi-get is closed");
        }
        if (resultOpen) {
            throw new IllegalStateException("close the previous streaming multi-get result first");
        }
    }
}
