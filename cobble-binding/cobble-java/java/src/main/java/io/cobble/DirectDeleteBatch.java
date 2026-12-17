package io.cobble;

import java.nio.Buffer;
import java.nio.ByteBuffer;

/**
 * Reusable keys for a single bucket and column. Appends copy the key immediately, so a borrowed
 * scan buffer may be advanced afterwards. Not thread-safe.
 */
public final class DirectDeleteBatch {
    private ByteBuffer encoded;
    private int size;

    public DirectDeleteBatch(int initialCapacity) {
        if (initialCapacity < 0) {
            throw new IllegalArgumentException("initialCapacity must be >= 0");
        }
        encoded = ByteBuffer.allocateDirect(Math.max(1, initialCapacity));
    }

    /** Copies {@code key[0, keyLength)} without changing the buffer position or limit. */
    public void delete(ByteBuffer key, int keyLength) {
        if (key == null || !key.isDirect()) {
            throw new IllegalArgumentException("key must be a direct ByteBuffer");
        }
        if (keyLength < 0 || keyLength > key.capacity()) {
            throw new IllegalArgumentException("keyLength out of range: " + keyLength);
        }
        prepareEntry(keyLength);
        ByteBuffer view = key.duplicate();
        ((Buffer) view).clear().limit(keyLength);
        encoded.put(view);
        size++;
    }

    /** Copies one key into the batch. */
    public void delete(byte[] key) {
        if (key == null) {
            throw new IllegalArgumentException("key must not be null");
        }
        prepareEntry(key.length);
        encoded.put(key);
        size++;
    }

    private void prepareEntry(int length) {
        int required;
        try {
            required = Math.addExact(encoded.position(), Math.addExact(Integer.BYTES, length));
        } catch (ArithmeticException overflow) {
            throw new IllegalArgumentException("direct delete batch is too large", overflow);
        }
        if (required > encoded.capacity()) {
            int capacity = (int) Math.min(Integer.MAX_VALUE, 2L * encoded.capacity());
            ByteBuffer replacement = ByteBuffer.allocateDirect(Math.max(required, capacity));
            ((Buffer) encoded).flip();
            replacement.put(encoded);
            encoded = replacement;
        }
        encoded.putInt(length);
    }

    /** Clears all keys while retaining the allocated buffer. */
    public void clear() {
        ((Buffer) encoded).clear();
        size = 0;
    }

    public int size() {
        return size;
    }

    public boolean isEmpty() {
        return size == 0;
    }

    /** Borrowed, length-prefixed keys for the raw and structured JNI bindings. */
    public ByteBuffer encodedBuffer() {
        ByteBuffer view = encoded.asReadOnlyBuffer();
        ((Buffer) view).flip();
        return view;
    }
}
