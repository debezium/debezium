/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.sink.batch;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.List;

import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.sink.SinkRecord;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

import io.debezium.bindings.kafka.KafkaDebeziumSinkRecord;
import io.debezium.doc.FixFor;
import io.debezium.metadata.CollectionId;
import io.debezium.sink.DebeziumSinkRecord;
import io.debezium.sink.SinkConnectorConfig;
import io.debezium.sink.TestSinkConnectorConfig;
import io.debezium.sink.TestSinkRecords;

@SuppressWarnings("java:S2187")
class DeduplicatingBufferTest {

    @Nested
    class KeyedMode {

        private DeduplicatingBuffer buffer;
        private CollectionId collectionId;

        @BeforeEach
        void setUp() {
            SinkConnectorConfig config = new TestSinkConnectorConfig()
                    .withPrimaryKeyMode(SinkConnectorConfig.PrimaryKeyMode.RECORD_KEY);
            buffer = new DeduplicatingBuffer(config, true);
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

        @FixFor("debezium/dbz#3363")
        @Test
        void shouldKeepBothRecordsWhenSameKeyHasDifferentFields() {
            KafkaDebeziumSinkRecord withX = TestSinkRecords.withFields("topic", "id", "key1", "x");
            KafkaDebeziumSinkRecord withY = TestSinkRecords.withFields("topic", "id", "key1", "y");

            buffer.enqueue(collectionId, withX);
            buffer.enqueue(collectionId, withY);

            List<Batch> batches = buffer.forcePoll();

            var records = batches.stream()
                    .flatMap(batch -> batch.stream().map(BatchRecord::record))
                    .toList();

            assertThat(records).containsExactly(withX, withY);
        }

        @FixFor("debezium/dbz#3363")
        @Test
        void shouldSeparateTopicsWithDifferentSchemasWritingToOneTable() {
            KafkaDebeziumSinkRecord first = TestSinkRecords.withFields("topic_a", "id", "1", "x");
            KafkaDebeziumSinkRecord second = TestSinkRecords.withFields("topic_b", "other_id", "1", "y");

            buffer.enqueue(collectionId, first);
            buffer.enqueue(collectionId, second);

            List<Batch> batches = buffer.forcePoll();
            assertThat(batches).hasSize(2);
            assertThat(batches.get(0).get(0).record()).isSameAs(first);
            assertThat(batches.get(1).get(0).record()).isSameAs(second);
        }

        @FixFor("debezium/dbz#3363")
        @Test
        void shouldNotStartNewBatchForDelete() {
            KafkaDebeziumSinkRecord before = TestSinkRecords.keyed("topic", "key1");
            Schema keySchema = before.keySchema();

            // A delete has no value schema, which must not count as a schema change
            KafkaDebeziumSinkRecord delete = new KafkaDebeziumSinkRecord(
                    new SinkRecord("topic", 0, keySchema, new Struct(keySchema).put("id", "key2"), null, null, 1),
                    ".*CloudEvents\\.Envelope$");

            buffer.enqueue(collectionId, before);
            buffer.enqueue(collectionId, delete);
            buffer.enqueue(collectionId, TestSinkRecords.keyed("topic", "key3"));

            List<Batch> batches = buffer.forcePoll();
            assertThat(batches).hasSize(1);
            assertThat(batches.get(0)).hasSize(3);
        }

        @FixFor("debezium/dbz#3363")
        @Test
        void shouldNotStartNewBatchWhenAnotherTableHasDifferentFields() {
            CollectionId tableA = new CollectionId("table_a");
            CollectionId tableB = new CollectionId("table_b");

            buffer.enqueue(tableA, TestSinkRecords.withFields("topic_a", "id", "1", "x"));
            buffer.enqueue(tableB, TestSinkRecords.withFields("topic_b", "id", "1", "y"));
            buffer.enqueue(tableA, TestSinkRecords.withFields("topic_a", "id", "2", "x"));

            List<Batch> batches = buffer.forcePoll();
            assertThat(batches).hasSize(1);
            assertThat(batches.get(0)).hasSize(3);
        }

        @FixFor("debezium/dbz#3363")
        @Test
        void pollShouldReleaseSealedBatchBeforeBatchSizeisReached() {
            KafkaDebeziumSinkRecord withX = TestSinkRecords.withFields("topic", "id", "key1", "x");
            KafkaDebeziumSinkRecord withY = TestSinkRecords.withFields("topic", "id", "key1", "y");

            buffer.enqueue(collectionId, withX);
            buffer.enqueue(collectionId, withY);

            List<Batch> sealed = buffer.poll();
            assertThat(sealed).hasSize(1);
            assertThat(sealed.get(0).get(0).record()).isSameAs(withX);

            List<Batch> remaining = buffer.forcePoll();
            assertThat(remaining).hasSize(1);
            assertThat(remaining.get(0).get(0).record()).isSameAs(withY);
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

        @Test
        void forcePollShouldSplitRemainingRecordsByBatchSize() {
            DeduplicatingBuffer smallBuffer = new DeduplicatingBuffer(new TestSinkConnectorConfig().withBatchSize(2), false);
            List<DebeziumSinkRecord> records = List.of(
                    TestSinkRecords.flat("topic", (byte) 1, "a"),
                    TestSinkRecords.flat("topic", (byte) 2, "b"),
                    TestSinkRecords.flat("topic", (byte) 3, "c"),
                    TestSinkRecords.flat("topic", (byte) 4, "d"),
                    TestSinkRecords.flat("topic", (byte) 5, "e"));
            records.forEach(record -> smallBuffer.enqueue(collectionId, record));

            List<Batch> batches = smallBuffer.forcePoll();

            assertThat(batches).extracting(Batch::size).containsExactly(2, 2, 1);
            assertThat(batches.stream().flatMap(batch -> batch.stream().map(BatchRecord::record)).toList())
                    .containsExactlyElementsOf(records);
            assertThat(smallBuffer.size()).isZero();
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

        @FixFor("debezium/dbz#3363")
        @Test
        void shouldStartNewBatchWhenFieldsChangeWithoutKey() {
            buffer.enqueue(collectionId, TestSinkRecords.withFields("topic", null, null, "x"));
            buffer.enqueue(collectionId, TestSinkRecords.withFields("topic", null, null, "y"));

            assertThat(buffer.forcePoll()).hasSize(2);
        }
    }
}
