package io.cobble;

import java.nio.Buffer;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.AbstractList;
import java.util.List;
import java.util.function.Function;
import java.util.function.Supplier;

/** Shared helpers for direct-memory Cobble Java APIs. */
public final class DirectIoUtils {
    private static final int MAX_CACHED_OVERFLOW_BYTES = 1024 * 1024;
    // Values are JDK objects so a long-lived thread cannot pin a Cobble classloader.
    private static final ThreadLocal<ByteBuffer> PENDING_OVERFLOW = new ThreadLocal<>();
    private static final ThreadLocal<ByteBuffer> IDLE_OVERFLOW = new ThreadLocal<>();

    private DirectIoUtils() {}

    public static long directAddress(ByteBuffer buffer) {
        if (buffer == null || !buffer.isDirect()) {
            throw new IllegalArgumentException("buffer must be a direct ByteBuffer");
        }
        return UnsafeAccess.directAddress(buffer);
    }

    public static ByteBuffer resolveEncodedBuffer(
            ByteBuffer ioBuffer, int encodedLength, Supplier<ByteBuffer> overflowBufferSupplier) {
        if (encodedLength >= 0) {
            return ioBuffer;
        }
        ByteBuffer overflowBuffer = overflowBufferSupplier.get();
        if (overflowBuffer == null) {
            throw new IllegalStateException("missing overflow direct buffer from JNI");
        }
        return overflowBuffer;
    }

    /**
     * Resolves the result of a direct read. For negative lengths, takes the overflow result on the
     * calling thread before the next overflow read. Nonnegative lengths return the input buffer
     * unchanged.
     */
    public static ByteBuffer resolveOwnedOverflowBuffer(ByteBuffer ioBuffer, int encodedLength) {
        return resolveEncodedBuffer(ioBuffer, encodedLength, DirectIoUtils::takeOverflowBuffer);
    }

    static ByteBuffer takeOverflowBuffer() {
        ByteBuffer buffer = PENDING_OVERFLOW.get();
        PENDING_OVERFLOW.set(null);
        return buffer;
    }

    // Called from JNI only on overflow. An unclaimed result may be superseded, but its buffer
    // is never reused for the new result.
    private static ByteBuffer acquireOverflowBuffer(int minimumCapacity) {
        ByteBuffer buffer = IDLE_OVERFLOW.get();
        if (buffer == null || buffer.capacity() < minimumCapacity) {
            buffer = ByteBuffer.allocateDirect(minimumCapacity);
        }
        IDLE_OVERFLOW.set(null);
        PENDING_OVERFLOW.set(buffer);
        return buffer;
    }

    // Called from JNI if writing an acquired buffer failed.
    private static void discardOverflowBuffer() {
        PENDING_OVERFLOW.set(null);
    }

    public static void copyKey(ByteBuffer target, byte[] key) {
        synchronized (target) {
            UnsafeAccess.copyMemory(key, 0, directAddress(target), key.length);
        }
    }

    public static void copyKey(ByteBuffer target, ByteBuffer keyBuffer, int keyLength) {
        ByteBuffer source = prefixView(keyBuffer, keyLength);
        ByteBuffer destination = prefixView(target, keyLength);
        destination.put(source);
    }

    /** Returns a stable direct copy of {@code source[0..length)}. */
    public static ByteBuffer copyDirectPrefix(ByteBuffer source, int length) {
        if (source == null || !source.isDirect()) {
            throw new IllegalArgumentException("source must be a direct ByteBuffer");
        }
        if (length < 0 || length > source.capacity()) {
            throw new IllegalArgumentException("length out of range: " + length);
        }
        ByteBuffer copy = ByteBuffer.allocateDirect(length);
        copy.put(prefixView(source, length));
        ((Buffer) copy).clear();
        return copy;
    }

    /**
     * Returns an exclusively owned, completed lease to the closing thread's single overflow slot.
     * Internal use only: caller-owned buffers and live views must never be returned.
     */
    public static void returnOverflowBuffer(ByteBuffer buffer) {
        if (buffer == null
                || !buffer.isDirect()
                || buffer.isReadOnly()
                || buffer.capacity() > MAX_CACHED_OVERFLOW_BYTES
                || PENDING_OVERFLOW.get() == buffer
                || IDLE_OVERFLOW.get() != null) {
            return;
        }
        ((Buffer) buffer).clear();
        buffer.order(ByteOrder.BIG_ENDIAN);
        IDLE_OVERFLOW.set(buffer);
    }

    // Bulk ByteBuffer copies retain both owners without locking two caller-provided buffers.
    // A prefix needs only a duplicate, not the extra slice required for an arbitrary offset.
    private static ByteBuffer prefixView(ByteBuffer source, int length) {
        ByteBuffer view = source.duplicate();
        ((Buffer) view).clear();
        ((Buffer) view).limit(length);
        return view;
    }

    public static void ensureRemaining(int totalLength, int offset, int size, String payloadName) {
        if (size < 0 || offset < 0 || offset > totalLength - size) {
            throw new IllegalStateException("malformed " + payloadName);
        }
    }

    public static int readLength(
            long address, int totalLength, int offset, String fieldName, String payloadName) {
        ensureRemaining(totalLength, offset, Integer.BYTES, payloadName);
        int value = UnsafeAccess.getIntBigEndian(address + offset);
        if (value < 0) {
            throw new IllegalStateException("invalid " + fieldName + ": " + value);
        }
        return value;
    }

    public static byte readByte(long address, int totalLength, int offset, String payloadName) {
        ensureRemaining(totalLength, offset, 1, payloadName);
        return UnsafeAccess.getByte(address + offset);
    }

    public static int readUnsignedByte(
            long address, int totalLength, int offset, String payloadName) {
        return readByte(address, totalLength, offset, payloadName) & 0xFF;
    }

    public static ByteBuffer slice(ByteBuffer source, int offset, int length, String payloadName) {
        ensureRemaining(source.capacity(), offset, length, payloadName);
        ByteBuffer view = source.duplicate();
        ((Buffer) view).clear();
        ((Buffer) view).position(offset);
        ((Buffer) view).limit(offset + length);
        return view.slice();
    }

    /** Validates a length-prefixed scan batch once and decodes borrowed rows on demand. */
    public static <T> List<T> decodeScanBatch(
            ByteBuffer encoded, int length, Function<ByteBuffer, T> decodeRow) {
        String payload = "direct scan batch";
        ensureRemaining(encoded.capacity(), 0, length, payload);
        long address = directAddress(encoded);
        int count = readLength(address, length, 0, "row count", payload);
        if (count > (length - Integer.BYTES) / Integer.BYTES) {
            throw new IllegalStateException("malformed direct scan batch");
        }
        // Each row starts one length prefix after the previous row's end.
        int[] ends = new int[count + 1];
        ends[0] = Integer.BYTES;
        for (int i = 0; i < count; i++) {
            int size = readLength(address, length, ends[i], "row length", payload);
            int start = ends[i] + Integer.BYTES;
            ensureRemaining(length, start, size, payload);
            ends[i + 1] = start + size;
        }
        if (ends[count] != length) {
            throw new IllegalStateException("malformed direct scan batch");
        }
        return new AbstractList<T>() {
            @Override
            public T get(int index) {
                if (index < 0 || index >= count) {
                    throw new IndexOutOfBoundsException("row index: " + index);
                }
                int start = ends[index] + Integer.BYTES;
                return decodeRow.apply(slice(encoded, start, ends[index + 1] - start, payload));
            }

            @Override
            public int size() {
                return count;
            }
        };
    }

    public static ByteBuffer[] decodeDirectColumnsCopy(long address, int encodedLength) {
        if (encodedLength <= 0) {
            throw new IllegalStateException("invalid direct payload length: " + encodedLength);
        }
        int offset = 0;
        int columnCount =
                readLength(address, encodedLength, offset, "column count", "direct payload");
        offset += Integer.BYTES;
        ByteBuffer[] columns = new ByteBuffer[columnCount];
        for (int i = 0; i < columnCount; i++) {
            int present = readUnsignedByte(address, encodedLength, offset, "direct payload");
            offset += 1;
            if (present == 0) {
                columns[i] = null;
                continue;
            }
            if (present != 1) {
                throw new IllegalStateException(
                        "invalid direct payload: bad presence flag "
                                + present
                                + " for column "
                                + i);
            }
            int length =
                    readLength(address, encodedLength, offset, "column length", "direct payload");
            offset += Integer.BYTES;
            ensureRemaining(encodedLength, offset, length, "direct payload");
            ByteBuffer column = ByteBuffer.allocateDirect(length);
            synchronized (column) {
                UnsafeAccess.copyMemory(address + offset, directAddress(column), length);
            }
            columns[i] = column;
            offset += length;
        }
        if (offset != encodedLength) {
            throw new IllegalStateException("invalid direct payload: trailing bytes");
        }
        return columns;
    }
}
