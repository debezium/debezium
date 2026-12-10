/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.storage.kafka.offset;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.ProducerFencedException;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.utils.Utils;
import org.apache.kafka.connect.runtime.distributed.DistributedConfig;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import io.debezium.config.Configuration;
import io.debezium.doc.FixFor;
import io.debezium.spi.storage.OffsetStore;
import io.debezium.spi.storage.TransactionalOffsetStorageWriter;
import io.debezium.spi.storage.TransactionalOffsetStore;
import io.strimzi.test.container.StrimziKafkaCluster;

/**
 * The Kafka offset store writing the offsets in the Kafka transaction of a producer, as a transactional sink would.
 */
public class TransactionalKafkaOffsetStoreIT {

    private static final String ENGINE = "engine";
    private static final Map<String, String> PARTITION = Map.of("server", "inventory");

    private static StrimziKafkaCluster kafka;

    private final List<OffsetStore> stores = new CopyOnWriteArrayList<>();
    private final List<Producer<byte[], byte[]>> producers = new ArrayList<>();
    private String offsetsTopic;

    @BeforeAll
    static void startKafka() {
        kafka = new StrimziKafkaCluster.StrimziKafkaClusterBuilder()
                .withNumberOfBrokers(1)
                .withAdditionalKafkaConfiguration(Map.of(
                        "transaction.state.log.replication.factor", "1",
                        "transaction.state.log.min.isr", "1"))
                .build();
        kafka.start();
    }

    @AfterAll
    static void stopKafka() {
        if (kafka != null) {
            kafka.stop();
        }
    }

    @BeforeEach
    void newTopic() {
        offsetsTopic = "offsets-" + UUID.randomUUID();
    }

    @AfterEach
    void close() {
        producers.forEach(Producer::close);
        stores.forEach(OffsetStore::stop);
    }

    @Test
    @FixFor("debezium/dbz#3265")
    void readsTheOffsetsOfCommittedTransactionsOnly() throws Exception {
        final TransactionalOffsetStore<Producer<byte[], byte[]>> store = startStore();
        final TransactionalOffsetStorageWriter<Producer<byte[], byte[]>> writer = store.createWriter(ENGINE);
        final Producer<byte[], byte[]> producer = transactionalProducer("sink");

        writer.offset(PARTITION, Map.of("lsn", 1L));
        flushInTransaction(writer, producer);
        producer.commitTransaction();
        writer.flushCommitted();
        assertThat(store.createReader(ENGINE).offset(PARTITION)).isEqualTo(Map.of("lsn", 1L));

        // The offsets of an aborted transaction are never read, and go to the next flush.
        writer.offset(PARTITION, Map.of("lsn", 2L));
        flushInTransaction(writer, producer);
        producer.abortTransaction();
        writer.flushAborted();
        assertThat(store.createReader(ENGINE).offset(PARTITION)).isEqualTo(Map.of("lsn", 1L));
        assertThat(startStore().createReader(ENGINE).offset(PARTITION)).isEqualTo(Map.of("lsn", 1L));

        flushInTransaction(writer, producer);
        producer.commitTransaction();
        writer.flushCommitted();
        assertThat(store.createReader(ENGINE).offset(PARTITION)).isEqualTo(Map.of("lsn", 2L));
        // A store that starts again reads the same offsets.
        assertThat(startStore().createReader(ENGINE).offset(PARTITION)).isEqualTo(Map.of("lsn", 2L));
    }

    @Test
    @FixFor("debezium/dbz#3265")
    void writesTheOffsetsOfAKeyToOnePartitionInAndOutOfTransactions() throws Exception {
        final TransactionalOffsetStore<Producer<byte[], byte[]>> store = startStore();
        final TransactionalOffsetStorageWriter<Producer<byte[], byte[]>> writer = store.createWriter(ENGINE);

        // Without a transaction, as before.
        writer.offset(PARTITION, Map.of("lsn", 1L));
        assertThat(writer.beginFlush(10, TimeUnit.SECONDS)).isTrue();
        writer.doFlush((error, result) -> {
        }).get(10, TimeUnit.SECONDS);

        // With a producer whose partitioner would send the record to another partition than Kafka's default partitioner.
        final Producer<byte[], byte[]> producer = transactionalProducer("sink", Map.of(ProducerConfig.PARTITIONER_CLASS_CONFIG,
                OtherPartitionPartitioner.class.getName()));
        writer.offset(PARTITION, Map.of("lsn", 2L));
        flushInTransaction(writer, producer);
        producer.commitTransaction();
        writer.flushCommitted();

        final List<ConsumerRecord<byte[], byte[]>> records = readOffsetsTopic();
        assertThat(records).hasSize(2);
        assertThat(records.get(0).partition()).isEqualTo(records.get(1).partition());
        assertThat(startStore().createReader(ENGINE).offset(PARTITION)).isEqualTo(Map.of("lsn", 2L));
    }

    @Test
    @FixFor("debezium/dbz#3265")
    void fencesAZombieThatWritesOffsetsWithTheSameTransactionalId() throws Exception {
        final TransactionalOffsetStore<Producer<byte[], byte[]>> store = startStore();
        final TransactionalOffsetStorageWriter<Producer<byte[], byte[]>> zombieWriter = store.createWriter(ENGINE);
        final Producer<byte[], byte[]> zombie = transactionalProducer("sink");
        zombieWriter.offset(PARTITION, Map.of("lsn", 1L));
        flushInTransaction(zombieWriter, zombie);

        // A new instance with the same transactional id fences the zombie and aborts its open transaction.
        final Producer<byte[], byte[]> current = transactionalProducer("sink");
        assertThatThrownBy(zombie::commitTransaction).isInstanceOf(ProducerFencedException.class);
        assertThat(startStore().createReader(ENGINE).offset(PARTITION)).isNull();

        final TransactionalOffsetStorageWriter<Producer<byte[], byte[]>> writer = store.createWriter(ENGINE);
        writer.offset(PARTITION, Map.of("lsn", 2L));
        flushInTransaction(writer, current);
        current.commitTransaction();
        writer.flushCommitted();
        assertThat(startStore().createReader(ENGINE).offset(PARTITION)).isEqualTo(Map.of("lsn", 2L));
    }

    @Test
    @FixFor("debezium/dbz#3265")
    void startsAfterACrashInTheMiddleOfACommitOnceTheParticipantInitializedItsTransactions() throws Exception {
        final TransactionalOffsetStore<Producer<byte[], byte[]>> store = startStore();
        final TransactionalOffsetStorageWriter<Producer<byte[], byte[]>> writer = store.createWriter(ENGINE);
        final Producer<byte[], byte[]> crashed = transactionalProducer("sink");
        writer.offset(PARTITION, Map.of("lsn", 1L));
        flushInTransaction(writer, crashed);
        // The process stops here, before its transaction ends.

        // The store of the next process reads the offsets topic to its end, which the open transaction holds back.
        final CompletableFuture<TransactionalOffsetStore<Producer<byte[], byte[]>>> restarted = CompletableFuture.supplyAsync(this::startStore);
        assertThatThrownBy(() -> restarted.get(5, TimeUnit.SECONDS)).isInstanceOf(TimeoutException.class);

        // The participant of the next process initializes its transactions with the same transactional id, which aborts the open one.
        transactionalProducer("sink");
        assertThat(restarted.get(30, TimeUnit.SECONDS).createReader(ENGINE).offset(PARTITION)).isNull();
    }

    private static void flushInTransaction(TransactionalOffsetStorageWriter<Producer<byte[], byte[]>> writer, Producer<byte[], byte[]> producer)
            throws Exception {
        assertThat(writer.beginFlush(10, TimeUnit.SECONDS)).isTrue();
        producer.beginTransaction();
        writer.doFlush(producer).get(10, TimeUnit.SECONDS);
    }

    @SuppressWarnings("unchecked")
    private TransactionalOffsetStore<Producer<byte[], byte[]>> startStore() {
        final Configuration config = Configuration.create()
                .with(DistributedConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers())
                .with(DistributedConfig.OFFSET_STORAGE_TOPIC_CONFIG, offsetsTopic)
                .with(DistributedConfig.OFFSET_STORAGE_PARTITIONS_CONFIG, 3)
                .with(DistributedConfig.OFFSET_STORAGE_REPLICATION_FACTOR_CONFIG, 1)
                .build();
        final OffsetStore store = new KafkaOffsetStoreProvider().create(config);
        assertThat(store).isInstanceOf(TransactionalOffsetStore.class);
        store.configure(config);
        store.start();
        stores.add(store);
        return (TransactionalOffsetStore<Producer<byte[], byte[]>>) store;
    }

    private Producer<byte[], byte[]> transactionalProducer(String transactionalId) {
        return transactionalProducer(transactionalId, Map.of());
    }

    private Producer<byte[], byte[]> transactionalProducer(String transactionalId, Map<String, String> overrides) {
        final Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers());
        props.put(ProducerConfig.TRANSACTIONAL_ID_CONFIG, transactionalId + "-" + offsetsTopic);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
        props.putAll(overrides);
        final Producer<byte[], byte[]> producer = new KafkaProducer<>(props);
        producer.initTransactions();
        producers.add(producer);
        return producer;
    }

    private List<ConsumerRecord<byte[], byte[]>> readOffsetsTopic() {
        final Map<String, Object> props = new HashMap<>();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers());
        props.put(ConsumerConfig.ISOLATION_LEVEL_CONFIG, "read_committed");
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
        try (KafkaConsumer<byte[], byte[]> consumer = new KafkaConsumer<>(props)) {
            final List<TopicPartition> partitions = consumer.partitionsFor(offsetsTopic).stream()
                    .map(info -> new TopicPartition(offsetsTopic, info.partition()))
                    .toList();
            consumer.assign(partitions);
            consumer.seekToBeginning(partitions);
            final List<ConsumerRecord<byte[], byte[]>> records = new ArrayList<>();
            for (int i = 0; i < 10 && records.size() < 2; i++) {
                consumer.poll(Duration.ofSeconds(1)).forEach(records::add);
            }
            return records;
        }
    }

    /**
     * Sends a record to the partition after the one of Kafka's default partitioner for its key.
     */
    public static class OtherPartitionPartitioner implements org.apache.kafka.clients.producer.Partitioner {

        @Override
        public int partition(String topic, Object key, byte[] keyBytes, Object value, byte[] valueBytes, org.apache.kafka.common.Cluster cluster) {
            final int partitions = cluster.partitionsForTopic(topic).size();
            return (Utils.toPositive(Utils.murmur2(keyBytes)) + 1) % partitions;
        }

        @Override
        public void close() {
        }

        @Override
        public void configure(Map<String, ?> configs) {
        }
    }
}
