/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.embedded.async;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import org.junit.jupiter.api.Test;

import io.debezium.doc.FixFor;
import io.debezium.engine.DebeziumEngine.CommittedOffsets;
import io.debezium.spi.storage.OffsetStorageWriter;
import io.debezium.spi.storage.OffsetStore;

class CommitTrackingOffsetStorageWriterTest {

    private static final Map<String, ?> PARTITION_A = Map.of("server", "a");
    private static final Map<String, ?> PARTITION_B = Map.of("server", "b");

    private final RecordingWriter store = new RecordingWriter();
    private final CommitTrackingOffsetStorageWriter writer = new CommitTrackingOffsetStorageWriter(store);

    @Test
    @FixFor("debezium/dbz#3265")
    void tellsTheOffsetsThatEachFlushStored() {
        writer.offset(PARTITION_A, Map.of("lsn", 1));
        writer.offset(PARTITION_A, Map.of("lsn", 2));
        writer.offset(PARTITION_B, Map.of("lsn", 7));

        assertThat(writer.beginFlush(1, TimeUnit.SECONDS)).isTrue();
        assertThat(store.flushed).isEqualTo(Map.of(PARTITION_A, Map.of("lsn", 2), PARTITION_B, Map.of("lsn", 7)));
        final CommittedOffsets first = writer.committed();
        assertThat(first.id()).isEqualTo(1);
        assertThat(first.offsets()).isEqualTo(Map.of(PARTITION_A, Map.of("lsn", 2), PARTITION_B, Map.of("lsn", 7)));
        assertThatThrownBy(() -> first.offsets().clear()).isInstanceOf(UnsupportedOperationException.class);

        writer.offset(PARTITION_A, Map.of("lsn", 3));
        assertThat(writer.beginFlush(1, TimeUnit.SECONDS)).isTrue();
        final CommittedOffsets second = writer.committed();
        assertThat(second.id()).isEqualTo(2);
        assertThat(second.offsets()).isEqualTo(Map.of(PARTITION_A, Map.of("lsn", 3)));
    }

    @Test
    @FixFor("debezium/dbz#3265")
    void leavesTheOffsetsMarkedDuringAFlushToTheNextOne() {
        writer.offset(PARTITION_A, Map.of("lsn", 1));
        assertThat(writer.beginFlush(1, TimeUnit.SECONDS)).isTrue();
        // Another task marks a record while the flush stores the offsets.
        writer.offset(PARTITION_B, Map.of("lsn", 5));
        assertThat(store.flushed).isEqualTo(Map.of(PARTITION_A, Map.of("lsn", 1)));
        assertThat(writer.committed().offsets()).isEqualTo(Map.of(PARTITION_A, Map.of("lsn", 1)));

        assertThat(writer.beginFlush(1, TimeUnit.SECONDS)).isTrue();
        assertThat(writer.committed().offsets()).isEqualTo(Map.of(PARTITION_B, Map.of("lsn", 5)));
    }

    @Test
    @FixFor("debezium/dbz#3265")
    void keepsTheOffsetsOfACanceledFlushForTheNextOne() {
        writer.offset(PARTITION_A, Map.of("lsn", 1));
        writer.offset(PARTITION_B, Map.of("lsn", 5));
        assertThat(writer.beginFlush(1, TimeUnit.SECONDS)).isTrue();
        writer.offset(PARTITION_A, Map.of("lsn", 2));
        writer.cancelFlush();
        assertThat(store.canceled).isTrue();

        // The offset marked during the canceled flush is newer than the one of the flush.
        assertThat(writer.beginFlush(1, TimeUnit.SECONDS)).isTrue();
        assertThat(writer.committed().offsets()).isEqualTo(Map.of(PARTITION_A, Map.of("lsn", 2), PARTITION_B, Map.of("lsn", 5)));
    }

    @Test
    @FixFor("debezium/dbz#3265")
    void keepsTheOffsetsWhenTheFlushCannotBegin() {
        writer.offset(PARTITION_A, Map.of("lsn", 1));
        store.beginFlushResult = false;
        assertThat(writer.beginFlush(1, TimeUnit.SECONDS)).isFalse();

        store.beginFlushResult = true;
        assertThat(writer.beginFlush(1, TimeUnit.SECONDS)).isTrue();
        assertThat(writer.committed().offsets()).isEqualTo(Map.of(PARTITION_A, Map.of("lsn", 1)));
    }

    @Test
    @FixFor("debezium/dbz#3265")
    void doesNotBeginAFlushWithoutOffsets() {
        assertThat(writer.beginFlush(1, TimeUnit.SECONDS)).isFalse();
        assertThat(store.flushes).isZero();
    }

    /**
     * Stands in for the writer of the offset store: it takes the offsets handed to it when a flush begins, and gives them back
     * when the flush is canceled, as {@code DefaultOffsetStorageWriter} does.
     */
    private static final class RecordingWriter implements OffsetStorageWriter {

        private Map<Map<String, ?>, Map<String, ?>> data = new HashMap<>();
        private Map<Map<String, ?>, Map<String, ?>> flushed;
        private boolean beginFlushResult = true;
        private boolean canceled;
        private int flushes;

        @Override
        public void offset(Map<String, ?> partition, Map<String, ?> offset) {
            data.put(partition, offset);
        }

        @Override
        public boolean beginFlush(long timeout, TimeUnit timeUnit) {
            if (!beginFlushResult || data.isEmpty()) {
                return false;
            }
            flushes++;
            flushed = data;
            data = new HashMap<>();
            return true;
        }

        @Override
        public void cancelFlush() {
            canceled = true;
            if (flushed != null) {
                flushed.putAll(data);
                data = flushed;
                flushed = null;
            }
        }

        @Override
        public Future<Void> doFlush(OffsetStore.Callback<Void> callback) {
            return CompletableFuture.completedFuture(null);
        }
    }
}
