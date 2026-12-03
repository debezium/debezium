/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.oracle.logminer.buffered;

import static org.assertj.core.api.Assertions.assertThat;

import org.ehcache.PersistentCacheManager;
import org.ehcache.config.builders.CacheConfigurationBuilder;
import org.ehcache.config.builders.CacheManagerBuilder;
import org.ehcache.config.builders.ResourcePoolsBuilder;
import org.ehcache.config.units.MemoryUnit;
import org.junit.jupiter.api.Test;

import io.debezium.config.Configuration;
import io.debezium.connector.oracle.OracleConnectorConfig;
import io.debezium.connector.oracle.OracleConnectorConfig.LogMiningBufferType;
import io.debezium.connector.oracle.logminer.buffered.ehcache.EhcacheCacheProvider;
import io.debezium.connector.oracle.logminer.buffered.ehcache.EhcacheTransaction;
import io.debezium.connector.oracle.logminer.buffered.ehcache.EhcacheTransactionFactory;
import io.debezium.doc.FixFor;

public class EhcacheTransactionCacheRestartTest extends AbstractTransactionCacheRestartTest<EhcacheTransaction> {

    private static final String CACHE_CONFIG = "<resources>" +
            "<heap unit=\"entries\">512</heap>" +
            "<disk unit=\"MB\" persistent=\"true\">64</disk>" +
            "</resources>";

    @Test
    @FixFor("debezium/dbz#2935")
    public void shouldStartOverBufferPersistedWithAnotherValueType() throws Exception {
        // Earlier versions persisted events and transactions as objects, which Ehcache refuses to open as chunks
        try (PersistentCacheManager previousRun = CacheManagerBuilder.newCacheManagerBuilder()
                .with(CacheManagerBuilder.persistence(dataDir.toFile()))
                .withCache(CacheProvider.EVENTS_CACHE_NAME, persistentStringCache())
                .withCache("transactions", persistentStringCache())
                .build(true)) {
            previousRun.getCache(CacheProvider.EVENTS_CACHE_NAME, String.class, String.class).put("0a000100aa000000-0", "event");
            previousRun.getCache("transactions", String.class, String.class).put("0a000100aa000000", "transaction");
        }

        try (CacheProvider<EhcacheTransaction> provider = createCacheProvider()) {
            assertThat(provider.getTransactionCache().isEmpty()).isTrue();
        }
    }

    @Override
    protected CacheProvider<EhcacheTransaction> createCacheProvider() {
        final Configuration config = Configuration.create()
                .with(OracleConnectorConfig.LOG_MINING_BUFFER_TYPE, LogMiningBufferType.EHCACHE.getValue())
                .with(OracleConnectorConfig.LOG_MINING_BUFFER_DROP_ON_STOP, Boolean.FALSE)
                .with(OracleConnectorConfig.LOG_MINING_BUFFER_EHCACHE_GLOBAL_CONFIG, "<persistence directory=\"" + dataDir + "\"/>")
                .with(OracleConnectorConfig.LOG_MINING_BUFFER_EHCACHE_EVENTS_CONFIG, CACHE_CONFIG)
                .with(OracleConnectorConfig.LOG_MINING_BUFFER_EHCACHE_PROCESSED_TRANSACTIONS_CONFIG, CACHE_CONFIG)
                .build();
        return new EhcacheCacheProvider(new OracleConnectorConfig(config));
    }

    @Override
    protected TransactionFactory<EhcacheTransaction> getTransactionFactory() {
        return new EhcacheTransactionFactory();
    }

    private static CacheConfigurationBuilder<String, String> persistentStringCache() {
        return CacheConfigurationBuilder.newCacheConfigurationBuilder(String.class, String.class,
                ResourcePoolsBuilder.newResourcePoolsBuilder().heap(16).disk(8, MemoryUnit.MB, true));
    }
}
