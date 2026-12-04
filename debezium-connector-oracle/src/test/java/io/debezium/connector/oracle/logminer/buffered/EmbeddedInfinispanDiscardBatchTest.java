/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.oracle.logminer.buffered;

import io.debezium.config.Configuration;
import io.debezium.connector.oracle.OracleConnectorConfig;
import io.debezium.connector.oracle.OracleConnectorConfig.LogMiningBufferType;
import io.debezium.connector.oracle.logminer.buffered.infinispan.EmbeddedInfinispanCacheProvider;
import io.debezium.connector.oracle.util.TestHelper;

public class EmbeddedInfinispanDiscardBatchTest extends AbstractDiscardBatchTest {

    @Override
    protected CacheProvider getCacheProvider(Configuration.Builder config) {
        final LogMiningBufferType bufferType = LogMiningBufferType.INFINISPAN_EMBEDDED;
        config.with(OracleConnectorConfig.LOG_MINING_BUFFER_TYPE, bufferType.getValue())
                .with(OracleConnectorConfig.LOG_MINING_BUFFER_DROP_ON_STOP, Boolean.TRUE);
        return new EmbeddedInfinispanCacheProvider(new OracleConnectorConfig(TestHelper.withDefaultInfinispanCacheConfigurations(bufferType, config).build()));
    }
}
