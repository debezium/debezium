/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.storage.redis.lettuce;

import io.debezium.storage.redis.offset.RedisOffsetBackingStoreIT;

public class LettuceOffsetBackingStoreIT extends RedisOffsetBackingStoreIT {

    @Override
    protected boolean supportsClusterMode() {
        // Rejected outright, which LettuceClientTest covers without needing a cluster
        return false;
    }
}
