/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.oracle.logminer.buffered;

import io.debezium.config.Configuration;
import io.debezium.connector.oracle.OracleConnectorConfig;
import io.debezium.connector.oracle.OracleConnectorConfig.LogMiningBufferType;
import io.debezium.connector.oracle.logminer.buffered.ehcache.EhcacheCacheProvider;
import io.debezium.connector.oracle.util.TestHelper;

public class EhcacheDiscardBatchTest extends AbstractDiscardBatchTest {

    @Override
    protected CacheProvider getCacheProvider(Configuration.Builder config) {
        config.with(OracleConnectorConfig.LOG_MINING_BUFFER_TYPE, LogMiningBufferType.EHCACHE.getValue())
                .with(OracleConnectorConfig.LOG_MINING_BUFFER_DROP_ON_STOP, Boolean.TRUE);
        return new EhcacheCacheProvider(new OracleConnectorConfig(TestHelper.withDefaultEhcacheConfigurations(config, 1024 * 66).build()));
    }
}
