/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.oracle.logminer.buffered.infinispan;

import java.util.Arrays;

import org.infinispan.commons.api.BasicCache;

import io.debezium.connector.oracle.logminer.buffered.packed.ChunkStore;

/**
 * A {@link ChunkStore} that keeps the sealed chunks in the Infinispan {@code events} cache, embedded or remote.
 *
 * @author Chris Cranford
 */
public class InfinispanChunkStore implements ChunkStore {

    private final BasicCache<String, byte[]> cache;

    public InfinispanChunkStore(BasicCache<String, byte[]> cache) {
        this.cache = cache;
    }

    @Override
    public void put(String key, byte[] bytes, int length) {
        // The cache marshals the whole array, so only the chunk's bytes are handed to it
        cache.put(key, length == bytes.length ? bytes : Arrays.copyOf(bytes, length));
    }

    @Override
    public byte[] get(String key) {
        return cache.get(key);
    }

    @Override
    public void remove(String key) {
        cache.remove(key);
    }

    @Override
    public void clear() {
        cache.clear();
    }
}
