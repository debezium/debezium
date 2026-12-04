/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.oracle.logminer.buffered.ehcache;

import java.util.Arrays;

import org.ehcache.Cache;

import io.debezium.connector.oracle.logminer.buffered.CacheProvider;
import io.debezium.connector.oracle.logminer.buffered.packed.ChunkStore;

/**
 * A {@link ChunkStore} that keeps the sealed chunks in the Ehcache {@code events} cache. A chunk that the cache
 * evicts would be lost, so an eviction fails the connector, as for any other buffer cache.
 *
 * @author Chris Cranford
 */
public class EhcacheChunkStore implements ChunkStore {

    private final Cache<String, byte[]> cache;
    private final EhcacheEvictionListener evictionListener;

    public EhcacheChunkStore(Cache<String, byte[]> cache, EhcacheEvictionListener evictionListener) {
        this.cache = cache;
        this.evictionListener = evictionListener;
    }

    @Override
    public void put(String key, byte[] bytes, int length) {
        // The cache serializes the whole array, so only the chunk's bytes are handed to it
        cache.put(key, length == bytes.length ? bytes : Arrays.copyOf(bytes, length));

        if (evictionListener.hasEvictionBeenSeen()) {
            throw new CacheCapacityExceededException(CacheProvider.EVENTS_CACHE_NAME);
        }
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
