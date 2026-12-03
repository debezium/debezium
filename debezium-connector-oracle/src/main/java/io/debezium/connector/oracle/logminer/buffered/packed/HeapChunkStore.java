/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.oracle.logminer.buffered.packed;

import java.util.HashMap;
import java.util.Map;

/**
 * A {@link ChunkStore} that keeps the sealed chunks on the JVM heap, each in the array it was handed, so that
 * sealing a chunk copies nothing.
 *
 * @author Chris Cranford
 */
public final class HeapChunkStore implements ChunkStore {

    private final Map<String, byte[]> chunks = new HashMap<>();

    @Override
    public void put(String key, byte[] bytes, int length) {
        chunks.put(key, bytes);
    }

    @Override
    public byte[] get(String key) {
        return chunks.get(key);
    }

    @Override
    public void remove(String key) {
        chunks.remove(key);
    }

    @Override
    public void clear() {
        chunks.clear();
    }
}
