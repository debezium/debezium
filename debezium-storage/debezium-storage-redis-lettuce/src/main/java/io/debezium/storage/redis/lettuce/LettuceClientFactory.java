/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.storage.redis.lettuce;

import io.debezium.DebeziumException;
import io.debezium.storage.redis.RedisClient;
import io.debezium.storage.redis.RedisClientFactory;
import io.debezium.storage.redis.RedisClientLibrary;
import io.debezium.storage.redis.RedisConnection;

/**
 * Creates the Lettuce-backed clients. Registered through {@link java.util.ServiceLoader}, so that
 * {@link RedisConnection} finds it whenever this module is on the classpath.
 */
public class LettuceClientFactory implements RedisClientFactory {

    @Override
    public RedisClientLibrary library() {
        return RedisClientLibrary.LETTUCE;
    }

    /**
     * Creates and connects a {@link LettuceClient}.
     *
     * @throws DebeziumException if cluster mode is enabled, which the Lettuce client does not yet support
     */
    @Override
    public RedisClient create(RedisConnection connection, String clientName) {
        if (connection.isClusterEnabled()) {
            throw new DebeziumException(
                    "The Lettuce client does not yet support Redis Cluster mode; use the Jedis client (debezium-storage-redis-jedis) for cluster mode.");
        }
        return LettuceClient.create(connection, clientName);
    }
}
