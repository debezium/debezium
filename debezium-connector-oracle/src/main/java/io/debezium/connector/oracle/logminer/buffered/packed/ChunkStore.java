/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.oracle.logminer.buffered.packed;

/**
 * Keeps the sealed payload chunks of the packed transaction buffer, while the per-event arrays and the open
 * chunk of each transaction stay on the heap. A sealed chunk is written once, read when its transaction
 * commits, and removed with its transaction.
 * <p>
 * The store is transient: the connector clears it when it starts and never reads a chunk written by a
 * previous run.
 *
 * @author Chris Cranford
 */
public interface ChunkStore {

    /**
     * Stores the bytes of a sealed chunk. The chunk no longer uses the array, so a store that keeps it as it is
     * does not need to copy it.
     *
     * @param key the chunk's key, unique while its transaction is buffered
     * @param bytes an array whose first {@code length} bytes are the chunk's, compressed when compression is enabled
     * @param length the number of bytes of the chunk
     */
    void put(String key, byte[] bytes, int length);

    /**
     * @param key the chunk's key
     * @return an array whose first bytes are the chunk's as they were stored, never {@code null} for a chunk that
     *         was stored
     */
    byte[] get(String key);

    /**
     * Removes a sealed chunk.
     *
     * @param key the chunk's key
     */
    void remove(String key);

    /**
     * Removes every chunk.
     */
    void clear();
}
