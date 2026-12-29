/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.storage.kafka.offset;

import java.util.Map;
import java.util.Optional;
import java.util.Set;

import org.apache.kafka.common.annotation.SuppressKafkaInternalApiUsage;
import org.apache.kafka.connect.storage.MemoryOffsetBackingStore;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import io.debezium.config.Configuration;
import io.debezium.spi.storage.OffsetStore;
import io.debezium.spi.storage.OffsetStoreProvider;
import io.debezium.storage.kafka.KafkaConnectOffsetStoreAdapter;

/**
 * Provider for Kafka Connect's {@link MemoryOffsetBackingStore}.
 * <p>
 * This provider wraps the Kafka Connect implementation for in-memory offset storage,
 * which is useful for testing and ephemeral deployments.
 *
 * @author Debezium Authors
 */
@SuppressKafkaInternalApiUsage("offset storage cannot be inlined")
public class KafkaMemoryOffsetProvider implements OffsetStoreProvider {

    private static final Logger LOGGER = LoggerFactory.getLogger(KafkaMemoryOffsetProvider.class);

    @Override
    public String getName() {
        return "memory";
    }

    @Override
    public OffsetStore create(Configuration config) {
        LOGGER.debug("Creating Kafka MemoryOffsetBackingStore");

        // Create MemoryOffsetBackingStore with connectorPartitions override
        // This method is required by Kafka Connect but not used in embedded mode
        MemoryOffsetBackingStore kafkaStore = new EmbeddedMemoryOffsetBackingStore();
        return new KafkaConnectOffsetStoreAdapter(kafkaStore,
                KafkaOffsetStoreConverter.jsonConverter(true),
                KafkaOffsetStoreConverter.jsonConverter(false));
    }

    @Override
    public Optional<String> getOffsetStoreClassName() {
        return Optional.of(MemoryOffsetBackingStore.class.getName());
    }

    @SuppressKafkaInternalApiUsage("offset storage cannot be inlined")
    private static class EmbeddedMemoryOffsetBackingStore extends MemoryOffsetBackingStore {
        @Override
        public Set<Map<String, Object>> connectorPartitions(String connectorName) {
            // Not used in embedded engine context
            return null;
        }
    }
}
