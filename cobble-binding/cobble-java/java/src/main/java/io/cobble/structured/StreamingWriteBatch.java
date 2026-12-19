package io.cobble.structured;

import io.cobble.internal.StreamingWriteBuffer;

import java.util.function.Consumer;

/**
 * Streams byte-column key/value pairs into fixed-size direct buffers and writes completed entries
 * in batches.
 *
 * <p>Write one key to {@link #output()}, call {@link #finishKey()}, write its value to the same
 * stream, then call {@link #finishElement()}. The batch submits automatically after completed
 * entries reach the configured buffer size. A key or value may span any number of buffers.
 */
public final class StreamingWriteBatch extends StreamingWriteBuffer {
    StreamingWriteBatch(int bufferSizeBytes, Consumer<Entries> writer) {
        super(bufferSizeBytes, writer);
    }
}
