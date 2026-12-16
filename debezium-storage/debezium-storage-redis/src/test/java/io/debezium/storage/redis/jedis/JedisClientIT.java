/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.storage.redis.jedis;

import io.debezium.storage.redis.RedisClient;
import io.debezium.storage.redis.RedisClientIT;

public class JedisClientIT extends RedisClientIT {

    @Override
    protected Class<? extends RedisClient> clientType() {
        return JedisClient.class;
    }
}
