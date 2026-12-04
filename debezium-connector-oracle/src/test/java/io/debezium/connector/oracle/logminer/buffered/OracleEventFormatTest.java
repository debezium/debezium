/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.oracle.logminer.buffered;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;

import org.junit.jupiter.api.Test;

import io.debezium.connector.oracle.Scn;
import io.debezium.connector.oracle.logminer.buffered.packed.ChunkCompressor;
import io.debezium.connector.oracle.logminer.buffered.packed.HeapChunkStore;
import io.debezium.connector.oracle.logminer.buffered.packed.PackedTransactionCache;
import io.debezium.connector.oracle.logminer.buffered.packed.TableDictionary;
import io.debezium.connector.oracle.logminer.events.EventType;
import io.debezium.connector.oracle.logminer.events.LogMinerRedoEvent;
import io.debezium.doc.FixFor;
import io.debezium.relational.TableId;

/**
 * The Oracle event format in the packed store: every field of a {@link LogMinerRedoEvent}, the SCN offsets, the
 * packed rs ids and the interned tables.
 *
 * @author Chris Cranford
 */
public class OracleEventFormatTest {

    private static final String TRANSACTION_ID = "0a000100aa000000";
    private static final Scn ANCHOR = Scn.valueOf(8_800_000L);
    private static final int SMALL_CHUNK = 256;
    private static final int GROWTH_MAX = 16;
    private static final TableId TABLE = TableId.parse("ORCLPDB1.DEBEZIUM.CUSTOMERS");
    private static final String ROW_ID = "AAAPmLAAMAAAAMdAAA";
    private static final String RS_ID = "0x000abc.00000def.0010";
    private static final Instant CHANGE_TIME = Instant.ofEpochMilli(1_760_000_000_123L);

    private final TableDictionary tables = new TableDictionary();
    private final OraclePayloadCodec codec = new OraclePayloadCodec();
    private final PackedTransactionCache<LogMinerRedoEvent, OracleEventFormat> cache = new PackedTransactionCache<>(new HeapChunkStore(), SMALL_CHUNK,
            GROWTH_MAX, ChunkCompressor.lz4());

    @Test
    @FixFor("debezium/dbz#2935")
    public void shouldReadBackEveryFieldInOrder() throws Exception {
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
        expected.forEach(event -> append(ANCHOR, event));

        assertThat(read()).isEqualTo(expected);
        for (int i = 0; i < expected.size(); i++) {
            assertThat(cache.get(TRANSACTION_ID, i)).isEqualTo(expected.get(i));
        }
    }

    @Test
    @FixFor("debezium/dbz#2935")
    public void shouldDoubleUntilTheStepReachesTheCap() throws Exception {
        for (int i = 0; i < 49; i++) {
            append(ANCHOR, insert(i));
        }

        assertThat(cache.format(TRANSACTION_ID).capacity()).isEqualTo(64);
        assertThat(read()).hasSize(49);
    }

    @Test
    @FixFor("debezium/dbz#2935")
    public void shouldStoreScnsRelativeToTheAnchorInBothDirections() throws Exception {
        final LogMinerRedoEvent earlier = insert(0, Scn.valueOf(1L));
        final LogMinerRedoEvent later = insert(1, Scn.valueOf(Long.MAX_VALUE - 1));
        append(ANCHOR, earlier);
        append(ANCHOR, later);

        assertThat(read()).containsExactly(earlier, later);
    }

    @Test
    @FixFor("debezium/dbz#2935")
    public void shouldStoreScnsBeyondTheLongRange() throws Exception {
        final Scn anchor = Scn.valueOf("18446744073709551000");
        final LogMinerRedoEvent before = insert(0, Scn.valueOf("18446744073709550990"));
        final LogMinerRedoEvent after = insert(1, Scn.valueOf("18446744073709551615"));
        append(anchor, before);
        append(anchor, after);

        assertThat(read()).containsExactly(before, after);
    }

    @Test
    @FixFor("debezium/dbz#2935")
    public void shouldCrossTheLongBoundaryFromALongAnchor() throws Exception {
        final LogMinerRedoEvent event = insert(0, Scn.valueOf("9223372036854775817"));
        append(Scn.valueOf(Long.MAX_VALUE - 10), event);

        assertThat(read()).containsExactly(event);
    }

    @Test
    @FixFor("debezium/dbz#2935")
    public void shouldKeepRsIdsThatAreNotPackedAndNullOnes() throws Exception {
        final LogMinerRedoEvent unpacked = event(EventType.INSERT, "1", TABLE);
        final LogMinerRedoEvent nullRsId = event(EventType.INSERT, null, TABLE);
        final LogMinerRedoEvent packed = event(EventType.INSERT, RS_ID, TABLE);
        append(ANCHOR, unpacked);
        append(ANCHOR, nullRsId);
        append(ANCHOR, packed);
        append(ANCHOR, event(EventType.UPDATE, "1", TABLE));

        assertThat(read().subList(0, 3)).containsExactly(unpacked, nullRsId, packed);
        final OracleEventFormat metadata = cache.format(TRANSACTION_ID);
        assertThat(metadata.sameRsId(0, 3)).isTrue();
        assertThat(metadata.sameRsId(0, 2)).isFalse();
        assertThat(metadata.sameRsId(1, 2)).isFalse();
        assertThat(metadata.sameRsId(2, 2)).isTrue();
    }

    @Test
    @FixFor("debezium/dbz#2935")
    public void shouldKeepNullTableAndInternTheOthers() throws Exception {
        final TableId other = TableId.parse("ORCLPDB1.DEBEZIUM.ORDERS");
        append(ANCHOR, event(EventType.INTERNAL, RS_ID, null));
        append(ANCHOR, event(EventType.INSERT, RS_ID, TABLE));
        append(ANCHOR, event(EventType.INSERT, RS_ID, other));
        append(ANCHOR, event(EventType.INSERT, RS_ID, TableId.parse("ORCLPDB1.DEBEZIUM.CUSTOMERS")));

        assertThat(tables.size()).isEqualTo(2);
        final OracleEventFormat metadata = cache.format(TRANSACTION_ID);
        assertThat(metadata.tableId(0)).isNull();
        assertThat(metadata.sameTable(1, 3)).isTrue();
        assertThat(metadata.sameTable(1, 2)).isFalse();

        final List<LogMinerRedoEvent> events = read();
        assertThat(events.get(0).getTableId()).isNull();
        assertThat(events.get(2).getTableId()).isEqualTo(other);
    }

    @Test
    @FixFor("debezium/dbz#2504")
    public void shouldTruncateAndAppendAgainAtTheSamePositions() throws Exception {
        final LogMinerRedoEvent unpacked = event(EventType.INSERT, "1", TABLE);
        for (int i = 0; i < 9; i++) {
            append(ANCHOR, insert(i));
        }
        append(ANCHOR, unpacked);
        append(ANCHOR, insert(10));

        assertThat(cache.truncateTo(TRANSACTION_ID, 9)).isEqualTo(2);
        final OracleEventFormat metadata = cache.format(TRANSACTION_ID);
        assertThat(metadata.count()).isEqualTo(9);

        // The position that held the unpacked rs id is given to an event with a packed one
        final LogMinerRedoEvent packed = insert(20);
        append(ANCHOR, packed);
        assertThat(metadata.rsId(9)).isEqualTo(RS_ID);
        final List<LogMinerRedoEvent> events = read();
        assertThat(events).hasSize(10);
        assertThat(events.get(8)).isEqualTo(insert(8));
        assertThat(events.get(9)).isEqualTo(packed);
    }

    @Test
    @FixFor("debezium/dbz#2504")
    public void shouldRemoveTheTransactionWhenTruncatedToZero() throws Exception {
        for (int i = 0; i < 9; i++) {
            append(ANCHOR, insert(i));
        }

        assertThat(cache.truncateTo(TRANSACTION_ID, 0)).isEqualTo(9);
        assertThat(cache.count(TRANSACTION_ID)).isZero();
        assertThat(cache.format(TRANSACTION_ID)).isNull();
        assertThat(cache.truncateTo(TRANSACTION_ID, 0)).isZero();

        // A transaction mined again from its start gets a new format
        final Scn anchor = Scn.valueOf(ANCHOR.longValue() + 100);
        append(anchor, insert(0, anchor));
        assertThat(read()).containsExactly(insert(0, anchor));
    }

    private void append(Scn anchor, LogMinerRedoEvent event) {
        cache.append(TRANSACTION_ID, () -> new OracleEventFormat(anchor, tables, codec, GROWTH_MAX), event);
    }

    private List<LogMinerRedoEvent> read() throws InterruptedException {
        final List<LogMinerRedoEvent> events = new ArrayList<>();
        cache.forEach(TRANSACTION_ID, position -> true, events::add);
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
