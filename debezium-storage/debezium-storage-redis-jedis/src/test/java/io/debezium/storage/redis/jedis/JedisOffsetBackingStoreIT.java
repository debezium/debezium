/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.storage.redis.jedis;

import io.debezium.storage.redis.offset.RedisOffsetBackingStoreIT;

public class JedisOffsetBackingStoreIT extends RedisOffsetBackingStoreIT {

    @Override
    protected boolean supportsClusterMode() {
        return true;
    }
}
