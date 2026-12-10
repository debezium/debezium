/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.storage.kafka.offset;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Future;

import org.apache.kafka.connect.json.JsonConverter;
import org.apache.kafka.connect.json.JsonConverterConfig;
import org.apache.kafka.connect.runtime.WorkerConfig;
import org.apache.kafka.connect.storage.Converter;
import org.apache.kafka.connect.storage.FileOffsetBackingStore;
import org.apache.kafka.connect.storage.OffsetBackingStore;

import io.debezium.config.Configuration;
import io.debezium.spi.storage.OffsetStore;
import io.debezium.spi.storage.OffsetStoreProvider;
import io.debezium.spi.storage.TransactionalOffsetStorageWriter;
import io.debezium.spi.storage.TransactionalOffsetStore;
import io.debezium.storage.kafka.KafkaConnectOffsetStorageWriterAdapter;
import io.debezium.storage.kafka.KafkaConnectOffsetStoreAdapter;

/**
 * A file offset store that can write the offsets in a {@link Transaction}: they are written to the file only when the transaction
 * is committed.
 */
public class TransactionalFileOffsetStoreProvider implements OffsetStoreProvider {

    public static final String NAME = "transactionalFileStore";

    @Override
    public String getName() {
        return NAME;
    }

    @Override
    public OffsetStore create(Configuration config) {
        final JsonConverter converter = new JsonConverter();
        converter.configure(Collections.singletonMap(JsonConverterConfig.SCHEMAS_ENABLE_CONFIG, "false"), true);
        return new Store(new FileOffsetBackingStore(converter), KafkaOffsetStoreConverter.jsonConverter(true), KafkaOffsetStoreConverter.jsonConverter(false));
    }

    /**
     * A transaction whose writes are applied when it is committed.
     */
    public static class Transaction {

        private final List<Map<ByteBuffer, ByteBuffer>> offsets = new ArrayList<>();
        private OffsetBackingStore store;
        private boolean ended;
        private volatile boolean held;

        /**
         * Makes the writes of the offsets in this transaction never complete, as with a destination that doesn't answer.
         */
        public void holdWrites() {
            held = true;
        }

        public synchronized void commit() throws Exception {
            if (ended) {
                throw new IllegalStateException("The transaction has ended");
            }
            ended = true;
            for (Map<ByteBuffer, ByteBuffer> values : offsets) {
                store.set(values, null).get();
            }
        }

        public synchronized void abort() {
            ended = true;
            offsets.clear();
        }

        public synchronized boolean hasOffsets() {
            return !offsets.isEmpty();
        }

        synchronized void write(OffsetBackingStore store, Map<ByteBuffer, ByteBuffer> values) {
            if (ended) {
                throw new IllegalStateException("The transaction has ended");
            }
            this.store = store;
            offsets.add(new HashMap<>(values));
        }
    }

    private static final class Store extends KafkaConnectOffsetStoreAdapter implements TransactionalOffsetStore<Transaction> {

        private final OffsetBackingStore fileStore;
        private final Converter keyConverter;
        private final Converter valueConverter;

        Store(OffsetBackingStore fileStore, Converter keyConverter, Converter valueConverter) {
            super(fileStore, keyConverter, valueConverter);
            this.fileStore = fileStore;
            this.keyConverter = keyConverter;
            this.valueConverter = valueConverter;
        }

        @Override
        public Class<Transaction> transactionType() {
            return Transaction.class;
        }

        @Override
        public TransactionalOffsetStorageWriter<Transaction> createWriter(String namespace) {
            final Routing routing = new Routing(fileStore);
            return new Writer(routing, new org.apache.kafka.connect.storage.OffsetStorageWriter(routing, namespace, keyConverter, valueConverter));
        }
    }

    private static final class Writer extends KafkaConnectOffsetStorageWriterAdapter implements TransactionalOffsetStorageWriter<Transaction> {

        private final Routing routing;

        Writer(Routing routing, org.apache.kafka.connect.storage.OffsetStorageWriter writer) {
            super(writer);
            this.routing = routing;
        }

        @Override
        public Future<Void> doFlush(Transaction transaction) throws Exception {
            if (transaction.held) {
                return new CompletableFuture<>();
            }
            routing.transaction.set(transaction);
            try {
                return getDelegate().doFlush((error, result) -> {
                });
            }
            finally {
                routing.transaction.remove();
            }
        }

        @Override
        public void flushCommitted() {
        }

        @Override
        public void flushAborted() {
            getDelegate().cancelFlush();
        }
    }

    private static final class Routing implements OffsetBackingStore {

        private final OffsetBackingStore delegate;
        private final ThreadLocal<Transaction> transaction = new ThreadLocal<>();

        Routing(OffsetBackingStore delegate) {
            this.delegate = delegate;
        }

        @Override
        public Future<Void> set(Map<ByteBuffer, ByteBuffer> values, org.apache.kafka.connect.util.Callback<Void> callback) {
            final Transaction current = transaction.get();
            if (current == null) {
                return delegate.set(values, callback);
            }
            current.write(delegate, values);
            if (callback != null) {
                callback.onCompletion(null, null);
            }
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public void start() {
        }

        @Override
        public void stop() {
        }

        @Override
        public Future<Map<ByteBuffer, ByteBuffer>> get(Collection<ByteBuffer> keys) {
            return delegate.get(keys);
        }

        @Override
        public Set<Map<String, Object>> connectorPartitions(String connectorName) {
            return delegate.connectorPartitions(connectorName);
        }

        @Override
        public void configure(WorkerConfig config) {
        }
    }

    @Override
    public Optional<String> getOffsetStoreClassName() {
        return Optional.empty();
    }
}
