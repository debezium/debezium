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
import org.infinispan.configuration.parsing.ParserRegistry;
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
    @FixFor("debezium/dbz#2935")
    public void shouldStartOverBufferPersistedWithAnUnknownValueType() throws Exception {
        // Earlier versions persisted events as ProtoStream messages whose schema this version no longer registers
        final GlobalConfigurationBuilder global = new GlobalConfigurationBuilder();
        global.serialization().addContextInitializer(new LegacyEventInitializer());
        try (DefaultCacheManager previousRun = new DefaultCacheManager(global.build())) {
            final String events = CacheProvider.EVENTS_CACHE_NAME;
            previousRun.defineConfiguration(events, new ParserRegistry().parse(cacheConfig(events)).getNamedConfigurationBuilders().get(events).build());
            previousRun.<String, LegacyEvent> getCache(events).put("0a000100aa000000-0", new LegacyEvent("event"));
        }

        try (CacheProvider<InfinispanTransaction> provider = createCacheProvider()) {
            assertThat(provider.getTransactionCache().isEmpty()).isTrue();
        }
    }

    @Override
    protected CacheProvider<InfinispanTransaction> createCacheProvider() {
        final Configuration config = Configuration.create()
                .with(OracleConnectorConfig.LOG_MINING_BUFFER_TYPE, LogMiningBufferType.INFINISPAN_EMBEDDED.getValue())
                .with(OracleConnectorConfig.LOG_MINING_BUFFER_DROP_ON_STOP, Boolean.FALSE)
                .with(OracleConnectorConfig.LOG_MINING_BUFFER_INFINISPAN_CACHE_GLOBAL, cacheConfig("global"))
                .with(OracleConnectorConfig.LOG_MINING_BUFFER_INFINISPAN_CACHE_EVENTS, cacheConfig(CacheProvider.EVENTS_CACHE_NAME))
                .with(OracleConnectorConfig.LOG_MINING_BUFFER_INFINISPAN_CACHE_PROCESSED_TRANSACTIONS,
                        cacheConfig(CacheProvider.PROCESSED_TRANSACTIONS_CACHE_NAME))
                .build();
        return new EmbeddedInfinispanCacheProvider(new OracleConnectorConfig(config));
    }

    @Override
    protected TransactionFactory<InfinispanTransaction> getTransactionFactory() {
        return new InfinispanTransactionFactory();
    }

    private String cacheConfig(String cacheName) {
        final String location = dataDir.resolve(cacheName).toString();
        return new ConfigurationBuilder()
                .persistence()
                .passivation(false)
                .addSoftIndexFileStore()
                .segmented(true)
                .preload(true)
                .shared(false)
                .ignoreModifications(false)
                .dataLocation(location)
                .indexLocation(location)
                .build()
                .toStringConfiguration(cacheName);
    }

    private record LegacyEvent(String data) {
    }

    private static class LegacyEventInitializer implements SerializationContextInitializer {

        @Override
        public void registerSchema(SerializationContext context) {
            context.registerProtoFiles(FileDescriptorSource.fromString("legacy.proto",
                    "package legacy; message LegacyEvent { optional string data = 1; }"));
        }

        @Override
        public void registerMarshallers(SerializationContext context) {
            context.registerMarshaller(new MessageMarshaller<LegacyEvent>() {
                @Override
                public LegacyEvent readFrom(ProtoStreamReader reader) throws IOException {
                    return new LegacyEvent(reader.readString("data"));
                }

                @Override
                public void writeTo(ProtoStreamWriter writer, LegacyEvent event) throws IOException {
                    writer.writeString("data", event.data());
                }

                @Override
                public Class<? extends LegacyEvent> getJavaClass() {
                    return LegacyEvent.class;
                }

                @Override
                public String getTypeName() {
                    return "legacy.LegacyEvent";
                }
            });
        }
    }
}
