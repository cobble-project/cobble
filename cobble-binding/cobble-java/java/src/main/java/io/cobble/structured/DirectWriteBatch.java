package io.cobble.structured;

import io.cobble.internal.DirectWriteBuffer;

import java.nio.ByteBuffer;

/** A reusable direct-buffer batch for byte-column puts or merges. */
public final class DirectWriteBatch extends DirectWriteBuffer {
    public DirectWriteBatch(int initialCapacity) {
        super(initialCapacity);
    }

    ByteBuffer encodedBuffer() {
        return encodedStorage();
    }
}
