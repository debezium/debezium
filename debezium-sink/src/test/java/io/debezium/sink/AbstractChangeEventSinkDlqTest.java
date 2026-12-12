/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.sink;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.catchThrowable;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.function.Predicate;

import org.apache.kafka.connect.sink.SinkRecord;
import org.junit.jupiter.api.Test;

import io.debezium.DebeziumException;
import io.debezium.bindings.kafka.KafkaDebeziumSinkRecord;
import io.debezium.connector.common.UUIDUtils;
import io.debezium.dlq.ErrorReporter;
import io.debezium.doc.FixFor;
import io.debezium.metadata.CollectionId;
import io.debezium.openlineage.ConnectorContext;
import io.debezium.sink.batch.Batch;
import io.debezium.sink.batch.BatchRecord;

class AbstractChangeEventSinkDlqTest {

    private final List<DebeziumSinkRecord> reported = new ArrayList<>();
    private final ErrorReporter recordingReporter = (record, e) -> reported.add(record);

    @FixFor("debezium/dbz#984")
    @Test
    void writeBatchWithoutReporterShouldPropagateFailure() {
        FailingChangeEventSink sink = new FailingChangeEventSink(null, record -> true, false);

        assertThatThrownBy(() -> sink.writeBatch(batchOf("a", "b")))
                .isInstanceOf(RuntimeException.class)
                .hasMessageContaining("write failed");
        assertThat(reported).isEmpty();
    }

    @FixFor("debezium/dbz#984")
    @Test
    void writeBatchShouldIsolateAndReportOnlyFailingRecords() {
        FailingChangeEventSink sink = new FailingChangeEventSink(recordingReporter, named("b"), false);

        sink.writeBatch(batchOf("a", "b", "c"));

        assertThat(reported).hasSize(1);
        assertThat(name(reported.get(0))).isEqualTo("b");
        assertThat(sink.writtenRecordNames).containsExactly("a", "c");
        assertThat(sink.getTotalRecordsWritten()).isEqualTo(2);
        assertThat(sink.getTotalRecordsReported()).isEqualTo(1);
    }

    @FixFor("debezium/dbz#984")
    @Test
    void writeBatchShouldReportSingleRecordBatchWithoutReplay() {
        FailingChangeEventSink sink = new FailingChangeEventSink(recordingReporter, named("a"), false);

        sink.writeBatch(batchOf("a"));

        assertThat(reported).hasSize(1);
        assertThat(sink.writeAttempts).isEqualTo(1);
        assertThat(sink.getTotalRecordsWritten()).isZero();
    }

    @FixFor("debezium/dbz#984")
    @Test
    void writeBatchShouldPropagateRetriableFailuresInsteadOfReporting() {
        FailingChangeEventSink sink = new FailingChangeEventSink(recordingReporter, record -> true, true);

        assertThatThrownBy(() -> sink.writeBatch(batchOf("a", "b")))
                .isInstanceOf(RuntimeException.class);
        assertThat(reported).isEmpty();
    }

    @FixFor("debezium/dbz#984")
    @Test
    void unrollShouldPropagateRetriableFailureMidway() {
        FailingChangeEventSink sink = new FailingChangeEventSink(recordingReporter, named("b"), false);
        sink.retriableAfterFirstFailure = true;

        assertThatThrownBy(() -> sink.writeBatch(batchOf("a", "b", "c")))
                .isInstanceOf(RuntimeException.class);
        assertThat(reported).isEmpty();
        assertThat(sink.writtenRecordNames).containsExactly("a");
    }

    @FixFor("debezium/dbz#984")
    @Test
    void throwingReporterShouldPropagateAndStopUnroll() {
        // When errors.tolerance=none the Kafka Connect errant record reporter throws on report();
        // the failure must propagate so the task fails as it would without a reporter.
        ErrorReporter throwingReporter = (record, e) -> {
            throw new RuntimeException("tolerance is none");
        };
        FailingChangeEventSink sink = new FailingChangeEventSink(throwingReporter, named("b"), false);

        assertThatThrownBy(() -> sink.writeBatch(batchOf("a", "b", "c")))
                .isInstanceOf(RuntimeException.class)
                .hasMessageContaining("tolerance is none");
        assertThat(sink.writtenRecordNames).containsExactly("a");
    }

    @FixFor("debezium/dbz#984")
    @Test
    void writeBatchWithReporterShouldNotInterceptSuccessfulBatches() {
        FailingChangeEventSink sink = new FailingChangeEventSink(recordingReporter, record -> false, false);

        sink.writeBatch(batchOf("a", "b"));

        assertThat(reported).isEmpty();
        assertThat(sink.writtenRecordNames).containsExactly("a", "b");
        assertThat(sink.writeAttempts).isEqualTo(1);
    }

    @Test
    void failedFlushShouldFailFurtherPutsAndFlushes() {
        FailingChangeEventSink sink = new FailingChangeEventSink(null, named("b"), false);
        sink.put(sinkRecords("a", "b"));

        Throwable failure = catchThrowable(sink::forceFlush);
        assertThat(failure).hasMessageContaining("write failed");

        assertFurtherPutsAndFlushesFail(sink, failure);
    }

    @Test
    void retriableFailureShouldFailFurtherPutsAndFlushesDespiteReporter() {
        FailingChangeEventSink sink = new FailingChangeEventSink(recordingReporter, named("b"), true);

        Throwable failure = catchThrowable(() -> sink.writeBatch(batchOf("a", "b")));
        assertThat(failure).isInstanceOf(TestRetriableException.class);

        assertFurtherPutsAndFlushesFail(sink, failure);
        assertThat(reported).isEmpty();
    }

    @Test
    void retriableFailureWhileIsolatingRecordsShouldFailFurtherPutsAndFlushes() {
        FailingChangeEventSink sink = new FailingChangeEventSink(recordingReporter, named("b"), false);
        sink.retriableAfterFirstFailure = true;

        Throwable failure = catchThrowable(() -> sink.writeBatch(batchOf("a", "b", "c")));
        assertThat(failure).isInstanceOf(TestRetriableException.class);

        assertFurtherPutsAndFlushesFail(sink, failure);
    }

    @Test
    void throwingReporterShouldFailFurtherPutsAndFlushes() {
        ErrorReporter throwingReporter = (record, e) -> {
            throw new RuntimeException("tolerance is none");
        };
        FailingChangeEventSink sink = new FailingChangeEventSink(throwingReporter, named("b"), false);

        Throwable failure = catchThrowable(() -> sink.writeBatch(batchOf("a", "b")));
        assertThat(failure).hasMessageContaining("tolerance is none");

        assertFurtherPutsAndFlushesFail(sink, failure);
    }

    @Test
    void reportedFailureShouldNotFailFurtherPutsAndFlushes() {
        FailingChangeEventSink sink = new FailingChangeEventSink(recordingReporter, named("b"), false);
        sink.writeBatch(batchOf("a", "b"));

        sink.put(sinkRecords("c"));
        sink.forceFlush();

        assertThat(reported).extracting(AbstractChangeEventSinkDlqTest::name).containsExactly("b");
        assertThat(sink.writtenRecordNames).containsExactly("a", "c");
    }

    /**
     * Asserts that after a write failure, neither a put nor a flush is accepted and no further record is written.
     */
    private static void assertFurtherPutsAndFlushesFail(FailingChangeEventSink sink, Throwable failure) {
        final List<String> writtenBeforeFailure = List.copyOf(sink.writtenRecordNames);

        assertThatThrownBy(() -> sink.put(sinkRecords("d")))
                .isInstanceOf(DebeziumException.class)
                .hasMessageContaining("A previous write failed")
                .cause().isSameAs(failure);
        assertThatThrownBy(sink::forceFlush)
                .isInstanceOf(DebeziumException.class)
                .hasMessageContaining("A previous write failed")
                .cause().isSameAs(failure);

        assertThat(sink.writtenRecordNames).isEqualTo(writtenBeforeFailure);
    }

    private static List<SinkRecord> sinkRecords(String... names) {
        List<SinkRecord> records = new ArrayList<>();
        byte id = 1;
        for (String name : names) {
            records.add(TestSinkRecords.flat("topic", id++, name).getOriginalKafkaRecord());
        }
        return records;
    }

    private static Predicate<DebeziumSinkRecord> named(String name) {
        return record -> name.equals(name(record));
    }

    private static String name(DebeziumSinkRecord record) {
        return record.getPayload().getString("name");
    }

    private static Batch batchOf(String... names) {
        List<BatchRecord> records = new ArrayList<>();
        byte id = 1;
        for (String name : names) {
            KafkaDebeziumSinkRecord record = TestSinkRecords.flat("topic", id++, name);
            records.add(new BatchRecord(new CollectionId("topic"), record));
        }
        return new Batch(records);
    }

    private static class FailingChangeEventSink extends AbstractChangeEventSink {

        final List<String> writtenRecordNames = new ArrayList<>();
        int writeAttempts;
        boolean retriableAfterFirstFailure;

        private final Predicate<DebeziumSinkRecord> failOn;
        private final boolean retriable;
        private boolean failed;

        FailingChangeEventSink(ErrorReporter errorReporter, Predicate<DebeziumSinkRecord> failOn, boolean retriable) {
            super(new TestSinkConnectorConfig(), errorReporter,
                    new ConnectorContext("Dummy", AbstractChangeEventSink.class.getName(), "-1", "1.0", UUIDUtils.generateNewUUID(), Map.of()));
            this.failOn = failOn;
            this.retriable = retriable;
        }

        @Override
        protected void doWriteBatch(Batch batch) {
            writeAttempts++;
            for (BatchRecord batchRecord : batch) {
                if (failOn.test(batchRecord.record())) {
                    boolean asRetriable = retriable || (retriableAfterFirstFailure && failed);
                    failed = true;
                    throw asRetriable ? new TestRetriableException() : new RuntimeException("write failed");
                }
            }
            batch.forEach(batchRecord -> writtenRecordNames.add(name(batchRecord.record())));
        }

        @Override
        protected boolean isRetriableWriteException(RuntimeException exception) {
            return exception instanceof TestRetriableException;
        }

        @Override
        public CollectionId getCollectionId(String collectionName) {
            return new CollectionId(collectionName);
        }

        @Override
        public void close() {
        }
    }

    private static class TestRetriableException extends RuntimeException {
    }
}
