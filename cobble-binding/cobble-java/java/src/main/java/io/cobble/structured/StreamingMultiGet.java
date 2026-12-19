package io.cobble.structured;

import io.cobble.internal.StreamingLookupBuffer;

import java.util.function.ToIntFunction;

/** Streams lookup keys into direct buffers and exposes results without per-value byte arrays. */
public final class StreamingMultiGet extends StreamingLookupBuffer {
    StreamingMultiGet(int bufferSizeBytes, ToIntFunction<Keys> reader) {
        super(bufferSizeBytes, reader);
    }

    /** Executes the accumulated keys and returns an ordered stream of optional byte values. */
    public StreamingMultiGetResult execute() {
        return new StreamingMultiGetResult(this, lookupEncoded());
    }
}
