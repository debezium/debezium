/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.storage.redis;

/**
 * Creates the {@link RedisClient} of one Redis driver library. Each client module, such as
 * {@code debezium-storage-redis-jedis} or {@code debezium-storage-redis-lettuce}, registers one
 * implementation through {@link java.util.ServiceLoader}, and {@link RedisConnection} picks the client
 * from the modules on the classpath.
 */
public interface RedisClientFactory {

    /**
     * @return the library whose clients this factory creates; never null
     */
    RedisClientLibrary library();

    /**
     * Creates and connects a client.
     *
     * @param connection the connection settings
     * @param clientName the name to report through {@code CLIENT SETNAME}
     * @return a connected client, not wrapped for {@code WAIT}
     * @throws RedisClientConnectionException if the connection could not be established
     */
    RedisClient create(RedisConnection connection, String clientName);
}
