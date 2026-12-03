/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.oracle.logminer.buffered.packed;

import static org.assertj.core.api.Assertions.assertThat;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.function.IntPredicate;

import org.junit.jupiter.api.Test;

import io.debezium.connector.oracle.Scn;
import io.debezium.connector.oracle.logminer.buffered.TableDictionary;
import io.debezium.connector.oracle.logminer.events.EventType;
import io.debezium.connector.oracle.logminer.events.LogMinerRedoEvent;
import io.debezium.doc.FixFor;
import io.debezium.relational.TableId;

/**
 * The packed store on its own: appends, chunks, growth, position filtering and the packed column forms.
 *
 * @author Chris Cranford
 */
public class PackedTransactionTest {

    private static final Scn ANCHOR = Scn.valueOf(8_800_000L);
    private static final int SMALL_CHUNK = 256;
    private static final int GROWTH_MAX = 16;
    private static final TableId TABLE = TableId.parse("ORCLPDB1.DEBEZIUM.CUSTOMERS");
    private static final String ROW_ID = "AAAPmLAAMAAAAMdAAA";
    private static final String RS_ID = "0x000abc.00000def.0010";
    private static final Instant CHANGE_TIME = Instant.ofEpochMilli(1_760_000_000_123L);

    private final TableDictionary tables = new TableDictionary();
    private final OraclePayloadCodec codec = new OraclePayloadCodec();
    private final HeapChunkStore store = new HeapChunkStore();

    @Test
    @FixFor("debezium/dbz#2935")
    public void shouldReadBackEveryFieldInOrder() throws Exception {
        final PackedTransaction transaction = transaction(ChunkCompressor.lz4());
        final List<LogMinerRedoEvent> expected = List.of(
                // Redo SQL over 64KB, with the redo thread beyond a single varint byte
                LogMinerRedoEvent.of(EventType.INSERT, ANCHOR, TABLE, ROW_ID, RS_ID, CHANGE_TIME, "CUSTOMERS", "USERS",
                        "insert into \"DEBEZIUM\".\"CUSTOMERS\"(\"DATA\") values ('" + "x".repeat(70_000) + "');", 0, "info", 5L, 1234L, 5678L, 1055,
                        false),
                // Nulls wherever the row allows them
                LogMinerRedoEvent.of(EventType.XML_BEGIN, Scn.valueOf(ANCHOR.longValue() + 1), TABLE, "AAAAAAAAAAAAAAAAAA", null, CHANGE_TIME,
                        null, null, null, 2, null, 6L, 0L, 0L, 1, false),
                // A rollback row without a table
                LogMinerRedoEvent.of(EventType.UPDATE, Scn.valueOf(ANCHOR.longValue() + 2), null, ROW_ID, RS_ID, CHANGE_TIME, "OTHER", "USERS",
                        "update \"DEBEZIUM\".\"OTHER\" set \"DATA\" = 'x';", 0, null, 7L, -1L, 0L, 2, true));
        expected.forEach(transaction::append);

        assertThat(read(transaction)).isEqualTo(expected);
        for (int i = 0; i < expected.size(); i++) {
            assertThat(transaction.get(i)).isEqualTo(expected.get(i));
        }
    }

    @Test
    @FixFor("debezium/dbz#2935")
    public void shouldSealFullChunksAndKeepTheLastOpen() {
        final PackedTransaction transaction = transaction(ChunkCompressor.lz4());
        appendUpTo(transaction, 12);

        // Each insert encodes to about 100 bytes, so 256 byte chunks hold two
        assertThat(transaction.chunkCount()).isGreaterThan(1);
        for (int chunk = 0; chunk < transaction.chunkCount() - 1; chunk++) {
            assertThat(transaction.isChunkSealed(chunk)).isTrue();
        }
        assertThat(transaction.isChunkSealed(transaction.chunkCount() - 1)).isFalse();
    }

    @Test
    @FixFor("debezium/dbz#2935")
    public void shouldStoreSealedChunksRawWithoutCompressor() throws Exception {
        final PackedTransaction transaction = transaction(null);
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
        final PackedTransaction transaction = transaction(ChunkCompressor.lz4());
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
        final PackedTransaction transaction = transaction(ChunkCompressor.lz4());
        transaction.append(insert(0));
        final int before = transaction.chunkCount();
        final LogMinerRedoEvent oversized = LogMinerRedoEvent.of(EventType.LOB_WRITE, ANCHOR, TABLE, ROW_ID, RS_ID, CHANGE_TIME, "CUSTOMERS",
                "USERS", "x".repeat(SMALL_CHUNK * 4), 0, null, 1L, 0L, 0L, 1, false);
        transaction.append(oversized);
        transaction.append(insert(1));

        assertThat(transaction.chunkCount()).isEqualTo(before + 2);
        assertThat(transaction.isChunkSealed(before)).isTrue();
        assertThat(read(transaction)).containsExactly(insert(0), oversized, insert(1));
    }

    @Test
    @FixFor("debezium/dbz#2935")
    public void shouldDoubleUntilTheStepReachesTheCap() throws Exception {
        final PackedTransaction transaction = transaction(null);
        assertThat(transaction.metadata().capacity()).isEqualTo(8);

        appendUpTo(transaction, 9);
        assertThat(transaction.metadata().capacity()).isEqualTo(16);
        appendUpTo(transaction, 17);
        assertThat(transaction.metadata().capacity()).isEqualTo(32);
        // The step is now the cap, so growth is linear from here
        appendUpTo(transaction, 33);
        assertThat(transaction.metadata().capacity()).isEqualTo(48);
        appendUpTo(transaction, 49);
        assertThat(transaction.metadata().capacity()).isEqualTo(64);
        assertThat(read(transaction)).hasSize(49);
    }

    @Test
    @FixFor("debezium/dbz#2935")
    public void shouldLeaveOutTheRejectedPositions() throws Exception {
        final PackedTransaction transaction = transaction(ChunkCompressor.lz4());
        appendUpTo(transaction, 12);

        final List<LogMinerRedoEvent> events = new ArrayList<>();
        final IntPredicate filter = position -> position != 1 && position != 2 && position != 11;
        transaction.forEach(filter, events::add);

        // Filtering changes neither the count nor the positions
        assertThat(transaction.count()).isEqualTo(12);
        assertThat(events).hasSize(9);
        assertThat(events.get(0)).isEqualTo(insert(0));
        assertThat(events.get(1)).isEqualTo(insert(3));
        assertThat(events.get(8)).isEqualTo(insert(10));
    }

    @Test
    @FixFor("debezium/dbz#2935")
    public void shouldStopWhenThePredicateReturnsFalse() throws Exception {
        final PackedTransaction transaction = transaction(null);
        appendUpTo(transaction, 5);

        final List<LogMinerRedoEvent> events = new ArrayList<>();
        transaction.forEach(position -> true, event -> events.add(event) && events.size() < 2);
        assertThat(events).hasSize(2);
    }

    @Test
    @FixFor("debezium/dbz#2935")
    public void shouldStoreScnsRelativeToTheAnchorInBothDirections() throws Exception {
        final PackedTransaction transaction = transaction(null);
        final LogMinerRedoEvent earlier = insert(0, Scn.valueOf(1L));
        final LogMinerRedoEvent later = insert(1, Scn.valueOf(Long.MAX_VALUE - 1));
        transaction.append(earlier);
        transaction.append(later);

        assertThat(read(transaction)).containsExactly(earlier, later);
    }

    @Test
    @FixFor("debezium/dbz#2935")
    public void shouldStoreScnsBeyondTheLongRange() throws Exception {
        final PackedTransaction transaction = new PackedTransaction("1", Scn.valueOf("18446744073709551000"), tables, codec, store, SMALL_CHUNK, GROWTH_MAX, null);
        final LogMinerRedoEvent before = insert(0, Scn.valueOf("18446744073709550990"));
        final LogMinerRedoEvent after = insert(1, Scn.valueOf("18446744073709551615"));
        transaction.append(before);
        transaction.append(after);

        assertThat(read(transaction)).containsExactly(before, after);
    }

    @Test
    @FixFor("debezium/dbz#2935")
    public void shouldCrossTheLongBoundaryFromALongAnchor() throws Exception {
        final PackedTransaction transaction = new PackedTransaction("1", Scn.valueOf(Long.MAX_VALUE - 10), tables, codec, store, SMALL_CHUNK, GROWTH_MAX, null);
        final LogMinerRedoEvent event = insert(0, Scn.valueOf("9223372036854775817"));
        transaction.append(event);

        assertThat(read(transaction)).containsExactly(event);
    }

    @Test
    @FixFor("debezium/dbz#2935")
    public void shouldKeepRsIdsThatAreNotPackedAndNullOnes() throws Exception {
        final PackedTransaction transaction = transaction(null);
        final LogMinerRedoEvent unpacked = event(EventType.INSERT, "1", TABLE);
        final LogMinerRedoEvent nullRsId = event(EventType.INSERT, null, TABLE);
        final LogMinerRedoEvent packed = event(EventType.INSERT, RS_ID, TABLE);
        transaction.append(unpacked);
        transaction.append(nullRsId);
        transaction.append(packed);
        transaction.append(event(EventType.UPDATE, "1", TABLE));

        assertThat(read(transaction).subList(0, 3)).containsExactly(unpacked, nullRsId, packed);
        assertThat(transaction.metadata().sameRsId(0, 3)).isTrue();
        assertThat(transaction.metadata().sameRsId(0, 2)).isFalse();
        assertThat(transaction.metadata().sameRsId(1, 2)).isFalse();
        assertThat(transaction.metadata().sameRsId(2, 2)).isTrue();
    }

    @Test
    @FixFor("debezium/dbz#2935")
    public void shouldKeepNullTableAndInternTheOthers() throws Exception {
        final PackedTransaction transaction = transaction(null);
        final TableId other = TableId.parse("ORCLPDB1.DEBEZIUM.ORDERS");
        transaction.append(event(EventType.INTERNAL, RS_ID, null));
        transaction.append(event(EventType.INSERT, RS_ID, TABLE));
        transaction.append(event(EventType.INSERT, RS_ID, other));
        transaction.append(event(EventType.INSERT, RS_ID, TableId.parse("ORCLPDB1.DEBEZIUM.CUSTOMERS")));

        assertThat(tables.size()).isEqualTo(2);
        assertThat(transaction.metadata().tableId(0)).isNull();
        assertThat(transaction.metadata().sameTable(1, 3)).isTrue();
        assertThat(transaction.metadata().sameTable(1, 2)).isFalse();

        final List<LogMinerRedoEvent> events = read(transaction);
        assertThat(events.get(0).getTableId()).isNull();
        assertThat(events.get(2).getTableId()).isEqualTo(other);
    }

    private PackedTransaction transaction(ChunkCompressor compressor) {
        return new PackedTransaction("1", ANCHOR, tables, codec, store, SMALL_CHUNK, GROWTH_MAX, compressor);
    }

    private static void appendUpTo(PackedTransaction transaction, int count) {
        while (transaction.count() < count) {
            transaction.append(insert(transaction.count()));
        }
    }

    private static List<LogMinerRedoEvent> read(PackedTransaction transaction) throws InterruptedException {
        final List<LogMinerRedoEvent> events = new ArrayList<>();
        transaction.forEach(position -> true, events::add);
        return events;
    }

    private static LogMinerRedoEvent insert(int number) {
        return insert(number, Scn.valueOf(ANCHOR.longValue() + number));
    }

    private static LogMinerRedoEvent insert(int number, Scn scn) {
        return LogMinerRedoEvent.of(EventType.INSERT, scn, TABLE, ROW_ID, RS_ID, CHANGE_TIME, "CUSTOMERS", "USERS",
                "insert into \"DEBEZIUM\".\"CUSTOMERS\"(\"ID\",\"NAME\") values ('" + number + "','Kafka');", 0, null, number, 70_123L, 70_124L, 1,
                false);
    }

    private static LogMinerRedoEvent event(EventType eventType, String rsId, TableId tableId) {
        return LogMinerRedoEvent.of(eventType, ANCHOR, tableId, ROW_ID, rsId, CHANGE_TIME, null, null, null, 2, "Object information not available",
                1L, -1L, 70_124L, 1, false);
    }
}
