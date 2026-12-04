/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.oracle.logminer.buffered;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;

import org.infinispan.configuration.cache.ConfigurationBuilder;
import org.infinispan.configuration.global.GlobalConfigurationBuilder;
import org.infinispan.manager.DefaultCacheManager;
import org.infinispan.protostream.FileDescriptorSource;
import org.infinispan.protostream.MessageMarshaller;
import org.infinispan.protostream.SerializationContext;
import org.infinispan.protostream.SerializationContextInitializer;
import org.junit.jupiter.api.Test;

import io.debezium.config.Configuration;
import io.debezium.connector.oracle.OracleConnectorConfig;
import io.debezium.connector.oracle.OracleConnectorConfig.LogMiningBufferType;
import io.debezium.connector.oracle.logminer.buffered.infinispan.EmbeddedInfinispanCacheProvider;
import io.debezium.connector.oracle.logminer.buffered.infinispan.InfinispanTransaction;
import io.debezium.connector.oracle.logminer.buffered.infinispan.InfinispanTransactionFactory;
import io.debezium.doc.FixFor;

public class EmbeddedInfinispanTransactionCacheRestartTest extends AbstractTransactionCacheRestartTest<InfinispanTransaction> {

    @Test
    @FixFor("debezium/dbz#2943")
    public void shouldClearBufferWrittenInAnUnknownFormatAfterRestart() throws Exception {
        // An earlier version wrote an event of a type this version does not register, and preloading it would
        // fail the start of the cache before the buffer could be cleared
        final GlobalConfigurationBuilder global = new GlobalConfigurationBuilder();
        global.serialization().addContextInitializer(new EarlierEventInitializer());
        try (DefaultCacheManager cacheManager = new DefaultCacheManager(global.build())) {
            cacheManager.defineConfiguration(CacheProvider.EVENTS_CACHE_NAME, cacheConfig(CacheProvider.EVENTS_CACHE_NAME).build());
            cacheManager.getCache(CacheProvider.EVENTS_CACHE_NAME).put("0a000200bb000000-1", new EarlierEvent("1"));
        }

        final CacheProvider<InfinispanTransaction> cacheProvider = createCacheProvider();
        try {
            assertThat(cacheProvider.getTransactionCache().isEmpty()).isTrue();
            assertThat(cacheProvider.getTransactionCache().getTransactionEvents()).isEqualTo(0);
        }
        finally {
            cacheProvider.close();
        }
    }

    @Override
    protected CacheProvider<InfinispanTransaction> createCacheProvider() {
        final Configuration config = Configuration.create()
                .with(OracleConnectorConfig.LOG_MINING_BUFFER_TYPE, LogMiningBufferType.INFINISPAN_EMBEDDED.getValue())
                .with(OracleConnectorConfig.LOG_MINING_BUFFER_DROP_ON_STOP, Boolean.FALSE)
                .with(OracleConnectorConfig.LOG_MINING_BUFFER_INFINISPAN_CACHE_GLOBAL, cacheConfigXml("global"))
                .with(OracleConnectorConfig.LOG_MINING_BUFFER_INFINISPAN_CACHE_TRANSACTIONS, cacheConfigXml(CacheProvider.TRANSACTIONS_CACHE_NAME))
                .with(OracleConnectorConfig.LOG_MINING_BUFFER_INFINISPAN_CACHE_EVENTS, cacheConfigXml(CacheProvider.EVENTS_CACHE_NAME))
                .with(OracleConnectorConfig.LOG_MINING_BUFFER_INFINISPAN_CACHE_PROCESSED_TRANSACTIONS,
                        cacheConfigXml(CacheProvider.PROCESSED_TRANSACTIONS_CACHE_NAME))
                .build();
        return new EmbeddedInfinispanCacheProvider(new OracleConnectorConfig(config));
    }

    @Override
    protected TransactionFactory<InfinispanTransaction> getTransactionFactory() {
        return new InfinispanTransactionFactory();
    }

    private String cacheConfigXml(String cacheName) {
        return cacheConfig(cacheName).build().toStringConfiguration(cacheName);
    }

    private ConfigurationBuilder cacheConfig(String cacheName) {
        final String location = dataDir.resolve(cacheName).toString();
        final ConfigurationBuilder builder = new ConfigurationBuilder();
        builder.persistence()
                .passivation(false)
                .addSoftIndexFileStore()
                .segmented(true)
                .preload(true)
                .shared(false)
                .ignoreModifications(false)
                .dataLocation(location)
                .indexLocation(location);
        return builder;
    }

    /**
     * An event of a type that only an earlier version registered.
     */
    private record EarlierEvent(String rsId) {
    }

    /**
     * The schema of the earlier version, registered only by the cache manager that writes the earlier buffer.
     */
    private static class EarlierEventInitializer implements SerializationContextInitializer {

        @Override
        public void registerSchema(SerializationContext context) {
            context.registerProtoFiles(FileDescriptorSource.fromString("earlier-event.proto",
                    "package debezium.test; message EarlierEvent { optional string rsId = 1; }"));
        }

        @Override
        public void registerMarshallers(SerializationContext context) {
            context.registerMarshaller(new MessageMarshaller<EarlierEvent>() {
                @Override
                public EarlierEvent readFrom(ProtoStreamReader reader) throws IOException {
                    return new EarlierEvent(reader.readString("rsId"));
                }

                @Override
                public void writeTo(ProtoStreamWriter writer, EarlierEvent event) throws IOException {
                    writer.writeString("rsId", event.rsId());
                }

                @Override
                public Class<? extends EarlierEvent> getJavaClass() {
                    return EarlierEvent.class;
                }

                @Override
                public String getTypeName() {
                    return "debezium.test.EarlierEvent";
                }
            });
        }
    }
}
