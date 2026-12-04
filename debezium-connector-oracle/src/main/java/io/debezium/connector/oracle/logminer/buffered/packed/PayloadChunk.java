/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.oracle.logminer.buffered.packed;

import java.nio.ByteBuffer;
import java.util.Arrays;

import io.debezium.DebeziumException;

/**
 * An append-only byte buffer that holds the encoded payloads of consecutive events of one transaction.
 * <p>
 * A chunk is open while events are appended to it and grows up to its capacity; once an event no longer
 * fits, the transaction seals it and starts another. Sealing hands the bytes in use to the {@link ChunkStore},
 * as the {@link ChunkCompressor} returns them, and drops the chunk's own buffer, so a sealed chunk costs only
 * what the store keeps until it is read at commit.
 * <p>
 * A truncation of the transaction can cut into a chunk, which then drops its bytes past the cut and is open
 * again, read back from the store first when it was sealed.
 *
 * @author Chris Cranford
 */
final class PayloadChunk {

    private final String key;
    private final int capacity;
    private final ChunkStore store;
    private final ChunkCompressor compressor;

    private byte[] data;
    private int length;
    private boolean sealed;

    /**
     * @param key the chunk's key in the store
     * @param capacity the most bytes the chunk accepts
     * @param initialSize the size of the first buffer, grown as needed up to the capacity
     * @param store the store that keeps the chunk once it is sealed
     * @param compressor the compressor applied when the chunk is sealed
     */
    PayloadChunk(String key, int capacity, int initialSize, ChunkStore store, ChunkCompressor compressor) {
        this.key = key;
        this.capacity = capacity;
        this.store = store;
        this.compressor = compressor;
        this.data = new byte[Math.min(capacity, initialSize)];
    }

    /**
     * @return whether {@code bytes} more bytes can be appended
     */
    boolean fits(int bytes) {
        return !sealed && length + bytes <= capacity;
    }

    /**
     * Copies bytes to the end of the chunk, which must {@link #fits fit}.
     *
     * @return the offset the bytes were written at
     */
    int append(byte[] source, int sourceOffset, int bytes) {
        final int needed = length + bytes;
        if (needed > data.length) {
            data = Arrays.copyOf(data, Math.min(capacity, Math.max(needed, data.length * 2)));
        }
        System.arraycopy(source, sourceOffset, data, length, bytes);
        final int offset = length;
        length = needed;
        return offset;
    }

    /**
     * Hands the bytes in use to the store, as the compressor returns them, and releases the buffer;
     * a no-op when already sealed.
     */
    void seal() {
        if (!sealed) {
            final ByteBuffer bytes = compressor.compress(data, length);
            store.put(key, bytes.array(), bytes.remaining());
            data = null;
            sealed = true;
        }
    }

    /**
     * @return the chunk's bytes, of which the first {@link #length()} are in use; the chunk's own buffer when
     *         it is open, or the bytes restored from the store when it is sealed
     */
    byte[] open() {
        if (!sealed) {
            return data;
        }
        final byte[] stored = store.get(key);
        if (stored == null) {
            throw new DebeziumException("The transaction buffer no longer has the payload chunk '" + key + "'. " +
                    "Its events cannot be read, so make sure that the cache that stores the buffer does not evict or expire entries.");
        }
        return compressor.decompress(stored, length);
    }

    /**
     * Drops the bytes from {@code newLength} on, so that the next append writes there. A sealed chunk is read back
     * from the store, decompressed if needed, and removed from the store, since it is open again; it keeps its key,
     * so sealing it again stores it under the same key.
     *
     * @param newLength the number of bytes to keep, not more than {@link #length()}
     */
    void resetTo(int newLength) {
        if (sealed) {
            data = open();
            store.remove(key);
            sealed = false;
        }
        length = newLength;
    }

    /**
     * Removes the chunk from the store when it was sealed.
     */
    void release() {
        if (sealed) {
            store.remove(key);
        }
    }

    int length() {
        return length;
    }

    boolean isSealed() {
        return sealed;
    }
}
