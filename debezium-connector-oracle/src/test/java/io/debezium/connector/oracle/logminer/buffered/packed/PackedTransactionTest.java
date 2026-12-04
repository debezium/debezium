/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.oracle.logminer.buffered.packed;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;

import org.junit.jupiter.api.Test;

import io.debezium.DebeziumException;
import io.debezium.doc.FixFor;

/**
 * The packed store on its own, with a format that knows nothing about any connector: appends, chunks, the chunk
 * store, position filtering and release.
 *
 * @author Chris Cranford
 */
public class PackedTransactionTest {

    private static final int SMALL_CHUNK = 256;
    private static final int GROWTH_MAX = 16;

    private final HeapChunkStore store = new HeapChunkStore();

    @Test
    @FixFor("debezium/dbz#2935")
    public void shouldLoadLz4() {
        // Otherwise the tests that pass the LZ4 compressor would silently run without compression
        assertThat(ChunkCompressor.lz4()).isNotSameAs(ChunkCompressor.NONE);
    }

    @Test
    @FixFor("debezium/dbz#2935")
    public void shouldReadBackEventsInOrder() throws Exception {
        final PackedTransaction<String, StringFormat> transaction = transaction(ChunkCompressor.lz4());
        appendUpTo(transaction, 40);

        final List<String> events = read(transaction);
        assertThat(events).hasSize(40);
        for (int i = 0; i < 40; i++) {
            assertThat(events.get(i)).isEqualTo(event(i));
            assertThat(transaction.get(i)).isEqualTo(event(i));
        }
    }

    @Test
    @FixFor("debezium/dbz#2935")
    public void shouldSealFullChunksAndKeepTheLastOpen() {
        final PackedTransaction<String, StringFormat> transaction = transaction(ChunkCompressor.lz4());
        appendUpTo(transaction, 12);

        // Each event encodes to about 100 bytes, so 256 byte chunks hold two
        assertThat(transaction.chunkCount()).isGreaterThan(1);
        for (int chunk = 0; chunk < transaction.chunkCount() - 1; chunk++) {
            assertThat(transaction.isChunkSealed(chunk)).isTrue();
        }
        assertThat(transaction.isChunkSealed(transaction.chunkCount() - 1)).isFalse();
    }

    @Test
    @FixFor("debezium/dbz#2935")
    public void shouldStoreSealedChunksRawWithoutCompressor() throws Exception {
        final PackedTransaction<String, StringFormat> transaction = transaction(ChunkCompressor.NONE);
        appendUpTo(transaction, 12);

        assertThat(transaction.chunkCount()).isGreaterThan(1);
        for (int chunk = 0; chunk < transaction.chunkCount() - 1; chunk++) {
            assertThat(transaction.isChunkSealed(chunk)).isTrue();
            assertThat(new String(store.get("1-" + chunk), StandardCharsets.UTF_8)).contains("insert into");
        }
        assertThat(transaction.isChunkSealed(transaction.chunkCount() - 1)).isFalse();
        assertThat(read(transaction)).hasSize(12);
    }

    @Test
    @FixFor("debezium/dbz#2935")
    public void shouldRemoveSealedChunksFromTheStoreWhenReleased() {
        final PackedTransaction<String, StringFormat> transaction = transaction(ChunkCompressor.lz4());
        appendUpTo(transaction, 12);
        final int sealed = transaction.chunkCount() - 1;
        for (int chunk = 0; chunk < sealed; chunk++) {
            assertThat(store.get("1-" + chunk)).isNotNull();
        }

        transaction.release();
        for (int chunk = 0; chunk < sealed; chunk++) {
            assertThat(store.get("1-" + chunk)).isNull();
        }
    }

    @Test
    @FixFor("debezium/dbz#2935")
    public void shouldGiveOversizedPayloadItsOwnChunk() throws Exception {
        final PackedTransaction<String, StringFormat> transaction = transaction(ChunkCompressor.lz4());
        transaction.append(event(0));
        final int before = transaction.chunkCount();
        final String oversized = "x".repeat(SMALL_CHUNK * 4);
        transaction.append(oversized);
        transaction.append(event(1));

        assertThat(transaction.chunkCount()).isEqualTo(before + 2);
        assertThat(transaction.isChunkSealed(before)).isTrue();
        assertThat(read(transaction)).containsExactly(event(0), oversized, event(1));
    }

    @Test
    @FixFor("debezium/dbz#2935")
    public void shouldLeaveOutTheRejectedPositions() throws Exception {
        final PackedTransaction<String, StringFormat> transaction = transaction(ChunkCompressor.lz4());
        appendUpTo(transaction, 12);

        final List<String> events = new ArrayList<>();
        transaction.forEach(position -> position != 1 && position != 2 && position != 11, events::add);

        // Filtering changes neither the count nor the positions
        assertThat(transaction.count()).isEqualTo(12);
        assertThat(events).hasSize(9);
        assertThat(events.get(0)).isEqualTo(event(0));
        assertThat(events.get(1)).isEqualTo(event(3));
        assertThat(events.get(8)).isEqualTo(event(10));
    }

    @Test
    @FixFor("debezium/dbz#2935")
    public void shouldStopWhenThePredicateReturnsFalse() throws Exception {
        final PackedTransaction<String, StringFormat> transaction = transaction(ChunkCompressor.NONE);
        appendUpTo(transaction, 5);

        final List<String> events = new ArrayList<>();
        transaction.forEach(position -> true, event -> events.add(event) && events.size() < 2);
        assertThat(events).hasSize(2);
    }

    @Test
    @FixFor("debezium/dbz#2935")
    public void shouldFailWhenTheStoreNoLongerHasASealedChunk() {
        final PackedTransaction<String, StringFormat> transaction = transaction(ChunkCompressor.lz4());
        appendUpTo(transaction, 12);
        assertThat(transaction.isChunkSealed(0)).isTrue();

        // What a cache that evicts or expires its entries does to a chunk
        store.remove("1-0");

        assertThatThrownBy(() -> read(transaction))
                .isInstanceOf(DebeziumException.class)
                .hasMessageContaining("no longer has the payload chunk '1-0'");
    }

    @Test
    @FixFor("debezium/dbz#2935")
    public void shouldDoubleUntilTheStepReachesTheCap() {
        assertThat(PackedTransaction.grownCapacity(8, 9, GROWTH_MAX)).isEqualTo(16);
        assertThat(PackedTransaction.grownCapacity(16, 17, GROWTH_MAX)).isEqualTo(32);
        // The step is now the cap, so growth is linear from here
        assertThat(PackedTransaction.grownCapacity(32, 33, GROWTH_MAX)).isEqualTo(48);
        assertThat(PackedTransaction.grownCapacity(48, 49, GROWTH_MAX)).isEqualTo(64);
    }

    @Test
    @FixFor("debezium/dbz#2504")
    public void shouldTruncateWithinTheOpenChunk() throws Exception {
        final PackedTransaction<String, StringFormat> transaction = transaction(ChunkCompressor.lz4());
        appendUpTo(transaction, 11);
        final int chunks = transaction.chunkCount();

        // Three events of about 70 bytes fit a chunk, so the tenth and eleventh share the open chunk
        transaction.truncateTo(10);
        assertThat(transaction.count()).isEqualTo(10);
        assertThat(transaction.chunkCount()).isEqualTo(chunks);
        assertThat(transaction.isChunkSealed(chunks - 1)).isFalse();

        appendUpTo(transaction, 14);
        assertThat(read(transaction)).isEqualTo(events(14));
    }

    @Test
    @FixFor("debezium/dbz#2504")
    public void shouldReopenASealedChunkTheCutFallsIn() throws Exception {
        for (ChunkCompressor compressor : new ChunkCompressor[]{ ChunkCompressor.lz4(), ChunkCompressor.NONE }) {
            store.clear();
            final PackedTransaction<String, StringFormat> transaction = transaction(compressor);
            appendUpTo(transaction, 12);
            assertThat(transaction.chunkCount()).isGreaterThan(2);
            assertThat(transaction.isChunkSealed(1)).isTrue();
            final int chunks = transaction.chunkCount();

            // The fourth event is in the second chunk, which was sealed, so it is read back and open again
            transaction.truncateTo(4);
            assertThat(transaction.count()).isEqualTo(4);
            assertThat(transaction.chunkCount()).isEqualTo(2);
            assertThat(transaction.isChunkSealed(0)).isTrue();
            assertThat(transaction.isChunkSealed(1)).isFalse();
            assertThat(store.get("1-0")).isNotNull();
            for (int chunk = 1; chunk < chunks; chunk++) {
                assertThat(store.get("1-" + chunk)).isNull();
            }
            assertThat(read(transaction)).isEqualTo(events(4));

            // The events appended again take the positions and the chunk keys they had before
            appendUpTo(transaction, 12);
            assertThat(transaction.chunkCount()).isEqualTo(chunks);
            assertThat(transaction.isChunkSealed(1)).isTrue();
            assertThat(read(transaction)).isEqualTo(events(12));
        }
    }

    @Test
    @FixFor("debezium/dbz#2504")
    public void shouldDropEveryChunkWhenTruncatedToZero() throws Exception {
        final PackedTransaction<String, StringFormat> transaction = transaction(ChunkCompressor.lz4());
        appendUpTo(transaction, 12);
        final int sealed = transaction.chunkCount() - 1;

        transaction.truncateTo(0);
        assertThat(transaction.count()).isZero();
        assertThat(transaction.chunkCount()).isZero();
        for (int chunk = 0; chunk < sealed; chunk++) {
            assertThat(store.get("1-" + chunk)).isNull();
        }

        appendUpTo(transaction, 3);
        assertThat(read(transaction)).isEqualTo(events(3));
    }

    @Test
    @FixFor("debezium/dbz#2504")
    public void shouldNotTruncateToTheCountOrMore() throws Exception {
        final PackedTransaction<String, StringFormat> transaction = transaction(ChunkCompressor.lz4());
        appendUpTo(transaction, 5);

        transaction.truncateTo(5);
        transaction.truncateTo(7);
        assertThat(read(transaction)).isEqualTo(events(5));
    }

    private PackedTransaction<String, StringFormat> transaction(ChunkCompressor compressor) {
        return new PackedTransaction<>("1", new StringFormat(), store, SMALL_CHUNK, GROWTH_MAX, compressor);
    }

    private static void appendUpTo(PackedTransaction<String, StringFormat> transaction, int count) {
        while (transaction.count() < count) {
            transaction.append(event(transaction.count()));
        }
    }

    private static List<String> read(PackedTransaction<String, StringFormat> transaction) throws InterruptedException {
        final List<String> events = new ArrayList<>();
        transaction.forEach(position -> true, events::add);
        return events;
    }

    private static List<String> events(int count) {
        final List<String> events = new ArrayList<>();
        for (int i = 0; i < count; i++) {
            events.add(event(i));
        }
        return events;
    }

    private static String event(int number) {
        return "insert into \"DEBEZIUM\".\"CUSTOMERS\"(\"ID\",\"NAME\") values ('" + number + "','Kafka');";
    }

    /**
     * A format whose events are strings, kept entirely in the payload.
     */
    private static final class StringFormat implements EventFormat<String> {

        private byte[] buffer = new byte[0];

        @Override
        public int append(String event) {
            buffer = event.getBytes(StandardCharsets.UTF_8);
            return buffer.length;
        }

        @Override
        public byte[] buffer() {
            return buffer;
        }

        @Override
        public String read(int position, byte[] payload, int offset, int length) {
            return new String(payload, offset, length, StandardCharsets.UTF_8);
        }

        @Override
        public void truncateTo(int count) {
            // Nothing is kept per position
        }
    }
}
