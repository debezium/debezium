/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.sink.batch;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.stream.Collectors;

import org.apache.kafka.connect.data.Struct;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

import io.debezium.bindings.kafka.KafkaDebeziumSinkRecord;
import io.debezium.doc.FixFor;
import io.debezium.metadata.CollectionId;
import io.debezium.sink.DebeziumSinkRecord;
import io.debezium.sink.SinkConnectorConfig;
import io.debezium.sink.SinkConnectorConfig.BufferMode;
import io.debezium.sink.TestSinkConnectorConfig;
import io.debezium.sink.TestSinkRecords;

@SuppressWarnings("java:S2187")
class DeduplicatingBufferTest {

    private static final String TOPIC = "topic";
    private static final int PARTITIONS = 3;

    @Nested
    class KeyedMode {

        private DeduplicatingBuffer buffer;
        private CollectionId collectionId;

        @BeforeEach
        void setUp() {
            buffer = new DeduplicatingBuffer(keyedConfig(BufferMode.DEDUPLICATION), true);
            collectionId = new CollectionId("test_table");
        }

        @FixFor("debezium/dbz#1185")
        @Test
        void shouldDeduplicateRecordsWithSameKey() {
            KafkaDebeziumSinkRecord record1 = TestSinkRecords.keyed("topic", "key1");
            KafkaDebeziumSinkRecord record2 = TestSinkRecords.keyed("topic", "key1");

            buffer.enqueue(collectionId, record1);
            buffer.enqueue(collectionId, record2);

            assertThat(buffer.size()).isEqualTo(1);

            List<Batch> batches = buffer.forcePoll();
            assertThat(batches).hasSize(1);
            assertThat(batches.get(0)).hasSize(1);
            assertThat(batches.get(0).get(0).record()).isSameAs(record2);
        }

        @FixFor("debezium/dbz#1185")
        @Test
        void shouldKeepRecordsWithDifferentKeys() {
            KafkaDebeziumSinkRecord record1 = TestSinkRecords.keyed("topic", "key1");
            KafkaDebeziumSinkRecord record2 = TestSinkRecords.keyed("topic", "key2");

            buffer.enqueue(collectionId, record1);
            buffer.enqueue(collectionId, record2);

            assertThat(buffer.size()).isEqualTo(2);
        }

        @FixFor("debezium/dbz#1185")
        @Test
        void shouldAcceptTruncateRecordWithoutKey() {
            DebeziumSinkRecord truncateRecord = TestSinkRecords.truncate("topic");

            buffer.truncate(collectionId, truncateRecord);

            assertThat(buffer.size()).isEqualTo(1);
            List<Batch> batches = buffer.forcePoll();
            assertThat(batches.get(0).get(0).record()).isSameAs(truncateRecord);
        }

        @FixFor("debezium/dbz#1185")
        @Test
        void truncateShouldRemoveRecordsAndAddTruncateEvent() {
            KafkaDebeziumSinkRecord record1 = TestSinkRecords.keyed("topic", "key1");
            KafkaDebeziumSinkRecord record2 = TestSinkRecords.keyed("topic", "key2");

            buffer.enqueue(collectionId, record1);
            buffer.enqueue(collectionId, record2);
            assertThat(buffer.size()).isEqualTo(2);

            DebeziumSinkRecord truncateRecord = TestSinkRecords.truncate("topic");

            buffer.truncate(collectionId, truncateRecord);

            assertThat(buffer.size()).isEqualTo(1);
            List<Batch> batches = buffer.forcePoll();
            assertThat(batches.get(0).get(0).record()).isSameAs(truncateRecord);
        }

        @FixFor("debezium/dbz#3202")
        @Test
        void shouldReplaceDeduplicatedRecordAtPositionOfFirstOccurrence() {
            buffer.enqueue(collectionId, keyed("key1", 0));
            buffer.enqueue(collectionId, keyed("key2", 1));
            buffer.enqueue(collectionId, keyed("key1", 2));

            assertThat(entries(buffer.forcePoll())).containsExactly("key1@2", "key2@1");
        }

        @FixFor("debezium/dbz#3202")
        @Test
        void pollShouldEmitUpdatedRecordAtPositionOfFirstOccurrence() {
            DeduplicatingBuffer smallBuffer = new DeduplicatingBuffer(keyedConfig(BufferMode.DEDUPLICATION).withBatchSize(2), true);

            smallBuffer.enqueue(collectionId, keyed("key1", 0));
            smallBuffer.enqueue(collectionId, keyed("key2", 1));
            smallBuffer.enqueue(collectionId, keyed("key3", 2));
            smallBuffer.enqueue(collectionId, keyed("key1", 3));

            assertThat(entries(smallBuffer.poll())).containsExactly("key1@3", "key2@1");
            assertThat(entries(smallBuffer.forcePoll())).containsExactly("key3@2");
        }
    }

    @Nested
    class KeyedAppendMode {

        private DeduplicatingBuffer buffer;
        private CollectionId collectionId;

        @BeforeEach
        void setUp() {
            buffer = new DeduplicatingBuffer(keyedConfig(BufferMode.DEDUPLICATION_APPEND), true);
            collectionId = new CollectionId("test_table");
        }

        @FixFor("debezium/dbz#3202")
        @Test
        void shouldDeduplicateRecordsWithSameKey() {
            KafkaDebeziumSinkRecord record1 = keyed("key1", 0);
            KafkaDebeziumSinkRecord record2 = keyed("key1", 1);

            buffer.enqueue(collectionId, record1);
            buffer.enqueue(collectionId, record2);

            assertThat(buffer.size()).isEqualTo(1);

            List<Batch> batches = buffer.forcePoll();
            assertThat(batches).hasSize(1);
            assertThat(batches.get(0)).hasSize(1);
            assertThat(batches.get(0).get(0).record()).isSameAs(record2);
        }

        @FixFor("debezium/dbz#3202")
        @Test
        void shouldKeepRecordsWithDifferentKeysInArrivalOrder() {
            buffer.enqueue(collectionId, keyed("key1", 0));
            buffer.enqueue(collectionId, keyed("key2", 1));
            buffer.enqueue(collectionId, keyed("key3", 2));

            assertThat(entries(buffer.forcePoll())).containsExactly("key1@0", "key2@1", "key3@2");
        }

        @FixFor("debezium/dbz#3202")
        @Test
        void shouldMoveDeduplicatedRecordToEndOfBuffer() {
            buffer.enqueue(collectionId, keyed("key1", 0));
            buffer.enqueue(collectionId, keyed("key2", 1));
            buffer.enqueue(collectionId, keyed("key1", 2));

            assertThat(buffer.size()).isEqualTo(2);
            assertThat(entries(buffer.forcePoll())).containsExactly("key2@1", "key1@2");
        }

        @FixFor("debezium/dbz#3202")
        @Test
        void shouldKeepBufferOrderedByOffsetOfLatestEventPerKey() {
            buffer.enqueue(collectionId, keyed("key1", 0));
            buffer.enqueue(collectionId, keyed("key2", 1));
            buffer.enqueue(collectionId, keyed("key3", 2));
            buffer.enqueue(collectionId, keyed("key2", 3));
            buffer.enqueue(collectionId, keyed("key1", 4));

            List<Batch> batches = buffer.forcePoll();

            assertThat(entries(batches)).containsExactly("key3@2", "key2@3", "key1@4");
            assertThat(batches.get(0).stream().map(r -> r.record().offset()).toList()).isSorted();
        }

        @FixFor("debezium/dbz#3202")
        @Test
        void repeatedUpdatesOfSameKeyShouldKeepOnlyLatestRecordAtEnd() {
            buffer.enqueue(collectionId, keyed("key1", 0));
            buffer.enqueue(collectionId, keyed("key2", 1));
            buffer.enqueue(collectionId, keyed("key1", 2));
            buffer.enqueue(collectionId, keyed("key1", 3));

            assertThat(buffer.size()).isEqualTo(2);
            assertThat(entries(buffer.forcePoll())).containsExactly("key2@1", "key1@3");
        }

        @FixFor("debezium/dbz#3202")
        @Test
        void shouldTreatSameKeyInDifferentCollectionsAsDistinctEntries() {
            CollectionId table1 = new CollectionId("table1");
            CollectionId table2 = new CollectionId("table2");

            buffer.enqueue(table1, keyed("key1", 0));
            buffer.enqueue(table2, keyed("key1", 1));
            buffer.enqueue(table1, keyed("key1", 2));

            assertThat(buffer.size()).isEqualTo(2);
            assertThat(entriesWithCollection(buffer.forcePoll())).containsExactly("table2:key1@1", "table1:key1@2");
        }

        @FixFor("debezium/dbz#3202")
        @Test
        void pollShouldEmitRecordsInOrderOfLatestEventPerKey() {
            DeduplicatingBuffer smallBuffer = new DeduplicatingBuffer(keyedConfig(BufferMode.DEDUPLICATION_APPEND).withBatchSize(2), true);

            smallBuffer.enqueue(collectionId, keyed("key1", 0));
            smallBuffer.enqueue(collectionId, keyed("key2", 1));
            smallBuffer.enqueue(collectionId, keyed("key3", 2));
            smallBuffer.enqueue(collectionId, keyed("key1", 3));

            assertThat(entries(smallBuffer.poll())).containsExactly("key2@1", "key3@2");
            assertThat(smallBuffer.size()).isEqualTo(1);
            assertThat(entries(smallBuffer.forcePoll())).containsExactly("key1@3");
        }

        @FixFor("debezium/dbz#3202")
        @Test
        void truncateShouldRemovePendingRecordsAndKeepLaterRecordsAfterIt() {
            buffer.enqueue(collectionId, keyed("key1", 0));
            buffer.enqueue(collectionId, keyed("key2", 1));
            buffer.truncate(collectionId, TestSinkRecords.truncate(TOPIC));
            buffer.enqueue(collectionId, keyed("key1", 3));

            assertThat(entries(buffer.forcePoll())).containsExactly("truncate", "key1@3");
        }

        @FixFor("debezium/dbz#3202")
        @Test
        void truncateShouldNotAffectOtherCollections() {
            CollectionId table1 = new CollectionId("table1");
            CollectionId table2 = new CollectionId("table2");

            buffer.enqueue(table1, keyed("key1", 0));
            buffer.enqueue(table2, keyed("key2", 1));
            buffer.enqueue(table1, keyed("key3", 2));
            buffer.truncate(table1, TestSinkRecords.truncate(TOPIC));
            buffer.enqueue(table2, keyed("key2", 4));

            assertThat(entriesWithCollection(buffer.forcePoll())).containsExactly("table1:truncate", "table2:key2@4");
        }

        @FixFor("debezium/dbz#3202")
        @Test
        void shouldKeepOffsetOrderWithinEachPartition() {
            buffer.enqueue(collectionId, keyed(0, "key1", 0));
            buffer.enqueue(collectionId, keyed(1, "key2", 0));
            buffer.enqueue(collectionId, keyed(0, "key3", 1));
            buffer.enqueue(collectionId, keyed(1, "key2", 1));
            buffer.enqueue(collectionId, keyed(0, "key1", 2));

            assertThat(entriesWithPartition(buffer.forcePoll())).containsExactly("p0:key3@1", "p1:key2@1", "p0:key1@2");
        }

        @FixFor("debezium/dbz#3202")
        @Test
        void shouldMoveKeyToEndWhenSameKeyArrivesFromAnotherPartition() {
            buffer.enqueue(collectionId, keyed(0, "key1", 5));
            buffer.enqueue(collectionId, keyed(0, "key2", 6));
            buffer.enqueue(collectionId, keyed(1, "key1", 0));

            // last-write-wins follows arrival order, offsets of different partitions are not comparable
            assertThat(entriesWithPartition(buffer.forcePoll())).containsExactly("p0:key2@6", "p1:key1@0");
        }

        @FixFor("debezium/dbz#3202")
        @ParameterizedTest
        @ValueSource(longs = { 1L, 42L, 4711L })
        void shouldEmitRecordsOfEachPartitionInOffsetOrderAcrossPolls(long seed) {
            final var smallBuffer = new DeduplicatingBuffer(keyedConfig(BufferMode.DEDUPLICATION_APPEND).withBatchSize(5), true);
            final var random = new Random(seed);
            final List<Input> input = randomInput(random, 1_000);
            final List<DebeziumSinkRecord> emitted = new ArrayList<>();

            for (Input entry : input) {
                entry.applyTo(smallBuffer);
                // simulates the end of a put() call, which polls the buffer for complete batches
                if (random.nextInt(4) == 0) {
                    emitted.addAll(records(smallBuffer.poll()));
                }
            }
            emitted.addAll(records(smallBuffer.forcePoll()));

            assertThat(emitted).hasSizeLessThan(input.size());
            final Map<Integer, List<Long>> offsetsByPartition = emitted.stream()
                    .filter(record -> !record.isTruncate())
                    .collect(Collectors.groupingBy(DebeziumSinkRecord::partition, Collectors.mapping(DebeziumSinkRecord::offset, Collectors.toList())));
            assertThat(offsetsByPartition).hasSize(PARTITIONS);
            offsetsByPartition.forEach((partition, offsets) -> assertThat(offsets)
                    .as("offsets emitted for partition %d", partition)
                    .isSorted()
                    .doesNotHaveDuplicates());
        }

        @FixFor("debezium/dbz#3202")
        @ParameterizedTest
        @ValueSource(longs = { 1L, 42L, 4711L })
        void shouldKeepSameRecordsAsDeduplicationModeAndOnlyChangeOrder(long seed) {
            final var deduplicationBuffer = new DeduplicatingBuffer(keyedConfig(BufferMode.DEDUPLICATION), true);

            for (Input entry : randomInput(new Random(seed), 1_000)) {
                entry.applyTo(buffer);
                entry.applyTo(deduplicationBuffer);
            }

            assertThat(buffer.size()).isEqualTo(deduplicationBuffer.size());
            assertThat(records(buffer.forcePoll())).containsExactlyInAnyOrderElementsOf(records(deduplicationBuffer.forcePoll()));
        }
    }

    @Nested
    class KeylessMode {

        private DeduplicatingBuffer buffer;
        private CollectionId collectionId;

        @BeforeEach
        void setUp() {
            buffer = new DeduplicatingBuffer(new TestSinkConnectorConfig(), false);
            collectionId = new CollectionId("test_table");
        }

        @FixFor("debezium/dbz#1185")
        @Test
        void shouldPreserveAllRecords() {
            DebeziumSinkRecord record1 = TestSinkRecords.flat("topic", (byte) 1, "a");
            DebeziumSinkRecord record2 = TestSinkRecords.flat("topic", (byte) 2, "b");
            DebeziumSinkRecord record3 = TestSinkRecords.flat("topic", (byte) 3, "c");

            buffer.enqueue(collectionId, record1);
            buffer.enqueue(collectionId, record2);
            buffer.enqueue(collectionId, record3);

            assertThat(buffer.size()).isEqualTo(3);

            List<Batch> batches = buffer.forcePoll();
            assertThat(batches).hasSize(1);
            assertThat(batches.get(0)).hasSize(3);
        }

        @FixFor("debezium/dbz#1185")
        @Test
        void truncateShouldRemoveRecordsForCollection() {
            DebeziumSinkRecord record1 = TestSinkRecords.flat("topic", (byte) 1, "a");
            DebeziumSinkRecord record2 = TestSinkRecords.flat("topic", (byte) 2, "b");
            DebeziumSinkRecord truncateRecord = TestSinkRecords.truncate("topic");

            buffer.enqueue(collectionId, record1);
            buffer.enqueue(collectionId, record2);
            assertThat(buffer.size()).isEqualTo(2);

            buffer.truncate(collectionId, truncateRecord);

            assertThat(buffer.size()).isEqualTo(1);
            List<Batch> batches = buffer.forcePoll();
            assertThat(batches.get(0).get(0).record()).isSameAs(truncateRecord);
        }

        @FixFor("debezium/dbz#1185")
        @Test
        void truncateShouldNotAffectOtherCollections() {
            CollectionId table1 = new CollectionId("table1");
            CollectionId table2 = new CollectionId("table2");
            DebeziumSinkRecord record1 = TestSinkRecords.flat("topic", (byte) 1, "a");
            DebeziumSinkRecord record2 = TestSinkRecords.flat("topic", (byte) 2, "b");
            DebeziumSinkRecord truncateRecord = TestSinkRecords.truncate("topic");

            buffer.enqueue(table1, record1);
            buffer.enqueue(table2, record2);

            buffer.truncate(table1, truncateRecord);

            assertThat(buffer.size()).isEqualTo(2);
            List<Batch> batches = buffer.forcePoll();
            assertThat(batches.get(0).get(0).collectionId()).isEqualTo(table2);
            assertThat(batches.get(0).get(1).collectionId()).isEqualTo(table1);
            assertThat(batches.get(0).get(1).record()).isSameAs(truncateRecord);
        }
    }

    @Nested
    class KeylessAppendMode {

        @FixFor("debezium/dbz#3202")
        @Test
        void shouldPreserveAllRecordsInArrivalOrderWithoutDeduplication() {
            DeduplicatingBuffer buffer = new DeduplicatingBuffer(
                    new TestSinkConnectorConfig().withBufferMode(BufferMode.DEDUPLICATION_APPEND), false);
            CollectionId collectionId = new CollectionId("test_table");
            DebeziumSinkRecord record1 = TestSinkRecords.flat(TOPIC, (byte) 1, "a");
            DebeziumSinkRecord record2 = TestSinkRecords.flat(TOPIC, (byte) 1, "a");
            DebeziumSinkRecord record3 = TestSinkRecords.flat(TOPIC, (byte) 2, "b");

            buffer.enqueue(collectionId, record1);
            buffer.enqueue(collectionId, record2);
            buffer.enqueue(collectionId, record3);

            assertThat(buffer.size()).isEqualTo(3);
            assertThat(records(buffer.forcePoll())).containsExactly(record1, record2, record3);
        }
    }

    @Nested
    class BufferModeValidation {

        @FixFor("debezium/dbz#3202")
        @ParameterizedTest
        @EnumSource(value = BufferMode.class, names = { "DEDUPLICATION", "DEDUPLICATION_APPEND" })
        void shouldAcceptDeduplicatingBufferModes(BufferMode mode) {
            assertThatCode(() -> new DeduplicatingBuffer(keyedConfig(mode), true)).doesNotThrowAnyException();
            assertThatCode(() -> new DeduplicatingBuffer(new TestSinkConnectorConfig().withBufferMode(mode), false)).doesNotThrowAnyException();
        }

        @FixFor("debezium/dbz#3202")
        @ParameterizedTest
        @ValueSource(booleans = { true, false })
        void shouldRejectPassthroughMode(boolean keyed) {
            assertThatThrownBy(() -> new DeduplicatingBuffer(keyedConfig(BufferMode.PASSTHROUGH), keyed))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("PASSTHROUGH")
                    .hasMessageContaining("DeduplicatingBuffer");
        }

        @FixFor("debezium/dbz#3202")
        @Test
        void shouldRejectMissingBufferMode() {
            assertThatThrownBy(() -> new DeduplicatingBuffer(keyedConfig(null), true))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("DeduplicatingBuffer");
        }
    }

    private static TestSinkConnectorConfig keyedConfig(BufferMode bufferMode) {
        return new TestSinkConnectorConfig()
                .withPrimaryKeyMode(SinkConnectorConfig.PrimaryKeyMode.RECORD_KEY)
                .withBufferMode(bufferMode);
    }

    private static KafkaDebeziumSinkRecord keyed(String key, long offset) {
        return TestSinkRecords.keyed(TOPIC, key, offset);
    }

    private static KafkaDebeziumSinkRecord keyed(int partition, String key, long offset) {
        return TestSinkRecords.keyed(TOPIC, partition, key, offset);
    }

    /**
     * A record to enqueue, or a truncate to apply, for a collection.
     */
    private record Input(CollectionId collectionId, DebeziumSinkRecord record) {

        void applyTo(DeduplicatingBuffer buffer) {
            if (record.isTruncate()) {
                buffer.truncate(collectionId, record);
            }
            else {
                buffer.enqueue(collectionId, record);
            }
        }
    }

    /**
     * Creates keyed records spread over a few collections, partitions and keys, with offsets increasing per partition
     * and an occasional truncate, so that keys are updated many times and across partitions.
     */
    private static List<Input> randomInput(Random random, int count) {
        final List<CollectionId> collections = List.of(new CollectionId("table1"), new CollectionId("table2"));
        final long[] nextOffsets = new long[PARTITIONS];
        final List<Input> input = new ArrayList<>(count);
        for (int i = 0; i < count; i++) {
            final var collectionId = collections.get(random.nextInt(collections.size()));
            if (random.nextInt(100) == 0) {
                input.add(new Input(collectionId, TestSinkRecords.truncate(TOPIC)));
            }
            else {
                final var partition = random.nextInt(PARTITIONS);
                input.add(new Input(collectionId, keyed(partition, "key" + random.nextInt(10), nextOffsets[partition]++)));
            }
        }
        return input;
    }

    private static List<DebeziumSinkRecord> records(List<Batch> batches) {
        return batches.stream().flatMap(Batch::stream).map(BatchRecord::record).toList();
    }

    // Renders buffered entries in emission order as "key@offset", or "truncate" for truncate events.
    private static List<String> entries(List<Batch> batches) {
        return batches.stream().flatMap(Batch::stream).map(DeduplicatingBufferTest::entry).toList();
    }

    private static List<String> entriesWithCollection(List<Batch> batches) {
        return batches.stream().flatMap(Batch::stream).map(r -> r.collectionId().name() + ":" + entry(r)).toList();
    }

    private static List<String> entriesWithPartition(List<Batch> batches) {
        return batches.stream().flatMap(Batch::stream).map(r -> "p" + r.record().partition() + ":" + entry(r)).toList();
    }

    private static String entry(BatchRecord batchRecord) {
        DebeziumSinkRecord record = batchRecord.record();
        if (record.isTruncate()) {
            return "truncate";
        }
        return ((Struct) record.key()).getString("id") + "@" + record.offset();
    }
}
