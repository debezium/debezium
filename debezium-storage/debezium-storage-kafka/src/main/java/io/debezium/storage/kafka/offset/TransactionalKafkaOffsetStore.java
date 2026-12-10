/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.storage.kafka.offset;

import java.nio.ByteBuffer;
import java.util.Collection;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.IsolationLevel;
import org.apache.kafka.common.utils.Utils;
import org.apache.kafka.connect.runtime.WorkerConfig;
import org.apache.kafka.connect.runtime.distributed.DistributedConfig;
import org.apache.kafka.connect.storage.Converter;
import org.apache.kafka.connect.storage.OffsetBackingStore;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import io.debezium.config.Configuration;
import io.debezium.config.EmbeddedWorkerConfig;
import io.debezium.spi.storage.TransactionalOffsetStorageWriter;
import io.debezium.spi.storage.TransactionalOffsetStore;
import io.debezium.storage.kafka.KafkaConnectOffsetStorageWriterAdapter;
import io.debezium.storage.kafka.KafkaConnectOffsetStoreAdapter;

/**
 * The Kafka offset store, which can also write the offsets in a Kafka transaction: the transaction of the producer with which a
 * transactional commit participant, such as a Kafka sink, writes its records to the same Kafka cluster. The participant then commits
 * its records and the offsets together.
 * <p>
 * The offsets are read with {@code isolation.level=read_committed}, so that the offsets written in a transaction that was aborted
 * are never read. Offsets written outside a transaction are read as before. At start, the store reads the offsets topic to its
 * end, so it waits for a transaction that is still open, for example the one of a process that stopped in the middle of a
 * commit. The participant aborts it by calling {@code initTransactions()} with the same {@code transactional.id} before the
 * engine starts.
 * <p>
 * The producer of the transaction must use {@code ByteArraySerializer} for keys and values, since the store sends the
 * serialized offsets with it. The engine checks only the type {@link Producer}, so other serializers fail at the first commit.
 * <p>
 * The offsets written in a transaction go to the partition of the offsets topic that Kafka Connect's {@code KafkaOffsetBackingStore}
 * chooses for their key, whatever the partitioner of the producer, so that each key stays in one partition of the compacted topic.
 *
 * @author Debezium Authors
 */
public class TransactionalKafkaOffsetStore extends KafkaConnectOffsetStoreAdapter implements TransactionalOffsetStore<Producer<byte[], byte[]>> {

    private static final Logger LOGGER = LoggerFactory.getLogger(TransactionalKafkaOffsetStore.class);

    private final TransactionRoutingBackingStore routing;
    private final Converter offsetKeyConverter;
    private final Converter offsetValueConverter;

    public TransactionalKafkaOffsetStore(OffsetBackingStore kafkaStore, Converter offsetKeyConverter, Converter offsetValueConverter) {
        super(kafkaStore, offsetKeyConverter, offsetValueConverter);
        this.routing = new TransactionRoutingBackingStore(kafkaStore);
        this.offsetKeyConverter = offsetKeyConverter;
        this.offsetValueConverter = offsetValueConverter;
    }

    @Override
    public void configure(Configuration config) {
        routing.topic = config.getString(DistributedConfig.OFFSET_STORAGE_TOPIC_CONFIG);
        super.configure(readCommitted(config.asMap()));
    }

    @Override
    public void configure(WorkerConfig workerConfig) {
        routing.topic = workerConfig.getString(DistributedConfig.OFFSET_STORAGE_TOPIC_CONFIG);
        super.configure(readCommitted(workerConfig.originalsStrings()));
    }

    // Kafka Connect's store passes the configuration to the consumer of the offsets topic.
    private static EmbeddedWorkerConfig readCommitted(Map<String, String> config) {
        final String isolationLevel = config.get(ConsumerConfig.ISOLATION_LEVEL_CONFIG);
        final String readCommitted = IsolationLevel.READ_COMMITTED.toString();
        if (isolationLevel != null && !isolationLevel.equalsIgnoreCase(readCommitted)) {
            LOGGER.warn("The Kafka offset store reads the offsets with {}={}, not {}, so that it never reads offsets of aborted transactions.",
                    ConsumerConfig.ISOLATION_LEVEL_CONFIG, readCommitted, isolationLevel);
        }
        final Map<String, String> withIsolation = new HashMap<>(config);
        withIsolation.put(ConsumerConfig.ISOLATION_LEVEL_CONFIG, readCommitted);
        return new EmbeddedWorkerConfig(withIsolation);
    }

    @Override
    @SuppressWarnings("unchecked")
    public Class<Producer<byte[], byte[]>> transactionType() {
        return (Class<Producer<byte[], byte[]>>) (Class<?>) Producer.class;
    }

    @Override
    public TransactionalOffsetStorageWriter<Producer<byte[], byte[]>> createWriter(String namespace) {
        return new Writer(routing, namespace, offsetKeyConverter, offsetValueConverter);
    }

    /**
     * Kafka Connect's writer, which serializes the offsets as the store reads them, over {@link TransactionRoutingBackingStore}, which
     * sends them with the producer of the transaction during {@link #doFlush(Producer)}.
     * <p>
     * Kafka Connect's writer considers a flush complete once the store wrote its offsets, which in a transaction is before the
     * transaction ends. So this writer keeps the offsets of the flush, and gives them back to the next flush when the transaction is
     * aborted, unless newer offsets of the same partitions were handed to it since.
     */
    private static final class Writer extends KafkaConnectOffsetStorageWriterAdapter implements TransactionalOffsetStorageWriter<Producer<byte[], byte[]>> {

        private final TransactionRoutingBackingStore routing;
        // The offsets handed to the writer since the last flush began, and the ones of the flush in progress.
        private Map<Map<String, ?>, Map<String, ?>> pending = new HashMap<>();
        private Map<Map<String, ?>, Map<String, ?>> flushing = Map.of();

        Writer(TransactionRoutingBackingStore routing, String namespace, Converter keyConverter, Converter valueConverter) {
            super(new org.apache.kafka.connect.storage.OffsetStorageWriter(routing, namespace, keyConverter, valueConverter));
            this.routing = routing;
        }

        @Override
        public synchronized void offset(Map<String, ?> partition, Map<String, ?> offset) {
            pending.put(partition, offset);
            super.offset(partition, offset);
        }

        @Override
        public synchronized boolean beginFlush(long timeout, TimeUnit timeUnit) {
            if (!super.beginFlush(timeout, timeUnit)) {
                return false;
            }
            flushing = pending;
            pending = new HashMap<>();
            return true;
        }

        @Override
        public synchronized void cancelFlush() {
            super.cancelFlush();
            restoreFlushing();
        }

        @Override
        public Future<Void> doFlush(Producer<byte[], byte[]> transaction) throws Exception {
            Objects.requireNonNull(transaction, "The transaction must not be null");
            final AtomicReference<Throwable> failure = new AtomicReference<>();
            final Future<Void> flush;
            routing.transaction.set(transaction);
            try {
                flush = getDelegate().doFlush((error, result) -> failure.compareAndSet(null, error));
            }
            finally {
                routing.transaction.remove();
            }
            if (flush == null) {
                // Kafka Connect's writer returns no future when it cannot serialize the offsets.
                throw new IllegalStateException("The offsets could not be serialized.", failure.get());
            }
            // Completes when the producer acknowledged the sends; the transaction is still open.
            return flush;
        }

        @Override
        public synchronized void flushCommitted() {
            // Kafka Connect's writer completed the flush when the offsets were written in the transaction.
            flushing = Map.of();
        }

        @Override
        public synchronized void flushAborted() {
            // Gives the offsets back to Kafka Connect's writer if the writes failed before the end of the transaction.
            super.cancelFlush();
            restoreFlushing();
        }

        // The offsets handed to the writer during the flush are newer than the ones of the flush, so they win.
        private void restoreFlushing() {
            flushing.forEach((partition, offset) -> {
                if (!pending.containsKey(partition)) {
                    pending.put(partition, offset);
                    super.offset(partition, offset);
                }
            });
            flushing = Map.of();
        }
    }

    /**
     * Kafka Connect's store, except that during {@link Writer#doFlush(Producer)} it writes the offsets with the producer of the
     * transaction instead of its own.
     */
    private static final class TransactionRoutingBackingStore implements OffsetBackingStore {

        private final OffsetBackingStore delegate;
        private final ThreadLocal<Producer<byte[], byte[]>> transaction = new ThreadLocal<>();
        private volatile String topic;

        TransactionRoutingBackingStore(OffsetBackingStore delegate) {
            this.delegate = delegate;
        }

        @Override
        public Future<Void> set(Map<ByteBuffer, ByteBuffer> values, org.apache.kafka.connect.util.Callback<Void> callback) {
            final Producer<byte[], byte[]> producer = transaction.get();
            if (producer == null) {
                return delegate.set(values, callback);
            }
            final CompletableFuture<Void> written = new CompletableFuture<>();
            written.whenComplete((result, error) -> {
                if (callback != null) {
                    callback.onCompletion(error, null);
                }
            });
            try {
                final int partitions = producer.partitionsFor(topic).size();
                final AtomicInteger pending = new AtomicInteger(values.size());
                for (Map.Entry<ByteBuffer, ByteBuffer> entry : values.entrySet()) {
                    final byte[] key = entry.getKey().array();
                    final byte[] value = entry.getValue() == null ? null : entry.getValue().array();
                    // The partition of Kafka's default partitioner for a key, which KafkaOffsetBackingStore uses.
                    final int partition = Utils.toPositive(Utils.murmur2(key)) % partitions;
                    producer.send(new ProducerRecord<>(topic, partition, key, value), (metadata, error) -> {
                        if (error != null) {
                            written.completeExceptionally(error);
                        }
                        else if (pending.decrementAndGet() == 0) {
                            written.complete(null);
                        }
                    });
                }
            }
            catch (RuntimeException e) {
                written.completeExceptionally(e);
            }
            return written;
        }

        @Override
        public void configure(WorkerConfig config) {
            delegate.configure(config);
        }

        @Override
        public void start() {
            delegate.start();
        }

        @Override
        public void stop() {
            delegate.stop();
        }

        @Override
        public Future<Map<ByteBuffer, ByteBuffer>> get(Collection<ByteBuffer> keys) {
            return delegate.get(keys);
        }

        @Override
        public Set<Map<String, Object>> connectorPartitions(String connectorName) {
            return delegate.connectorPartitions(connectorName);
        }
    }
}
