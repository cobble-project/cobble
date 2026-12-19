package io.cobble.structured;

import io.cobble.internal.StreamingLookupResult;

/** Ordered values returned by {@link StreamingMultiGet}. */
public final class StreamingMultiGetResult extends StreamingLookupResult {
    StreamingMultiGetResult(StreamingMultiGet owner, int encodedLength) {
        super(owner, encodedLength);
    }
}
