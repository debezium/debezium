/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.oracle.logminer.buffered;

import io.debezium.config.Configuration;
import io.debezium.connector.oracle.OracleConnectorConfig;
import io.debezium.connector.oracle.logminer.buffered.memory.MemoryCacheProvider;

public class MemoryDiscardBatchTest extends AbstractDiscardBatchTest {

    @Override
    protected CacheProvider getCacheProvider(Configuration.Builder config) {
        return new MemoryCacheProvider(new OracleConnectorConfig(config.build()));
    }
}
