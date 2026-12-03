/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.oracle.logminer.buffered;

import java.util.Arrays;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;

import io.debezium.connector.oracle.logminer.events.EventType;
import io.debezium.connector.oracle.logminer.events.LogMinerEvent;
import io.debezium.connector.oracle.logminer.events.RowIdCodec;
import io.debezium.connector.oracle.logminer.events.RsIdCodec;
import io.debezium.relational.TableId;

/**
 * The fields of a transaction's events that {@link PartialRollbackFilter} reads, kept in one primitive array
 * per field and indexed by the event's position in the transaction: the event type with the rollback flag,
 * the row id and rs id in their packed forms, the table as a number from a {@link TableDictionary} and the
 * transaction sequence. About 40 bytes per event, without an object per event.
 * <p>
 * Positions are only ever appended, so an event's position never changes. The arrays double until a growth
 * step reaches the configured cap and grow by the cap from then on.
 *
 * @author Chris Cranford
 */
public final class EventMetadataColumns {

    private static final int MIN_CAPACITY = 8;
    private static final byte ROLLBACK_FLAG = (byte) 0x80;
    private static final long NULL_RS_ID = -1L;
    private static final long UNPACKED_RS_ID = -2L;
    private static final EventType[] EVENT_TYPES = EventType.values();

    private final TableDictionary tables;
    private final int growthMax;

    private int count;
    private byte[] type;
    private long[] rowIdHigh;
    private long[] rowIdLow;
    private long[] rsIdBlockSequence;
    private short[] rsIdOffset;
    private int[] table;
    private long[] sequence;

    // Only an rs id that is not in the packed form is kept as a string, keyed by event position
    private Map<Integer, String> unpackedRsIds;

    /**
     * @param tables the dictionary that interns the events' tables
     * @param initialCapacity the number of events to size the arrays for
     * @param growthMax the most positions the arrays grow by at a time
     */
    public EventMetadataColumns(TableDictionary tables, int initialCapacity, int growthMax) {
        this.tables = tables;
        this.growthMax = growthMax;
        final int capacity = Math.max(MIN_CAPACITY, initialCapacity);
        type = new byte[capacity];
        rowIdHigh = new long[capacity];
        rowIdLow = new long[capacity];
        rsIdBlockSequence = new long[capacity];
        rsIdOffset = new short[capacity];
        table = new int[capacity];
        sequence = new long[capacity];
    }

    /**
     * The capacity to grow to for {@code needed} positions: doubling until the step reaches {@code growthMax},
     * then growing by {@code growthMax} each time.
     */
    static int grownCapacity(int capacity, int needed, int growthMax) {
        return Math.max(needed, capacity + Math.min(capacity, growthMax));
    }

    /**
     * Appends an event's fields.
     *
     * @param event the event, should not be {@code null}
     * @return the event's position
     */
    public int append(LogMinerEvent event) {
        if (count == type.length) {
            final int capacity = grownCapacity(type.length, count + 1, growthMax);
            type = Arrays.copyOf(type, capacity);
            rowIdHigh = Arrays.copyOf(rowIdHigh, capacity);
            rowIdLow = Arrays.copyOf(rowIdLow, capacity);
            rsIdBlockSequence = Arrays.copyOf(rsIdBlockSequence, capacity);
            rsIdOffset = Arrays.copyOf(rsIdOffset, capacity);
            table = Arrays.copyOf(table, capacity);
            sequence = Arrays.copyOf(sequence, capacity);
        }

        final int id = count++;
        type[id] = (byte) (event.getEventType().ordinal() | (event.isRollbackFlag() ? ROLLBACK_FLAG : 0));
        rowIdHigh[id] = event.getRowId().high();
        rowIdLow[id] = event.getRowId().low();
        storeRsId(id, event.getRsId());
        table[id] = tables.intern(event.getTableId());
        sequence[id] = event.getTransactionSequence();
        return id;
    }

    /**
     * @return the number of positions, which is the next event's position
     */
    public int count() {
        return count;
    }

    /**
     * @return the capacity of the arrays
     */
    public int capacity() {
        return type.length;
    }

    public EventType eventType(int id) {
        return EVENT_TYPES[type[id] & 0x7F];
    }

    public boolean isRollback(int id) {
        return (type[id] & ROLLBACK_FLAG) != 0;
    }

    public TableId tableId(int id) {
        return tables.get(table[id]);
    }

    public boolean sameTable(int first, int second) {
        return table[first] == table[second];
    }

    public RowIdCodec.Packed rowId(int id) {
        return new RowIdCodec.Packed(rowIdHigh[id], rowIdLow[id]);
    }

    public boolean sameRowId(int first, int second) {
        return rowIdHigh[first] == rowIdHigh[second] && rowIdLow[first] == rowIdLow[second];
    }

    public boolean hasEmptyRowId(int id) {
        return rowIdHigh[id] == RowIdCodec.EMPTY_ROW_ID.high() && rowIdLow[id] == RowIdCodec.EMPTY_ROW_ID.low();
    }

    public String rowIdAsString(int id) {
        return RowIdCodec.decode(rowId(id));
    }

    public boolean sameRsId(int first, int second) {
        if (rsIdBlockSequence[first] == UNPACKED_RS_ID || rsIdBlockSequence[second] == UNPACKED_RS_ID) {
            return Objects.equals(rsId(first), rsId(second));
        }
        return rsIdBlockSequence[first] == rsIdBlockSequence[second] && rsIdOffset[first] == rsIdOffset[second];
    }

    public String rsId(int id) {
        final long blockSequence = rsIdBlockSequence[id];
        if (blockSequence == NULL_RS_ID) {
            return null;
        }
        if (blockSequence == UNPACKED_RS_ID) {
            return unpackedRsIds.get(id);
        }
        return RsIdCodec.decode(blockSequence, rsIdOffset[id]);
    }

    public long sequence(int id) {
        return sequence[id];
    }

    private void storeRsId(int id, String rsId) {
        final RsIdCodec.Packed packed = RsIdCodec.encode(rsId);
        if (packed != null) {
            rsIdBlockSequence[id] = packed.blockSequence();
            rsIdOffset[id] = packed.offset();
            return;
        }
        rsIdOffset[id] = 0;
        if (rsId == null) {
            rsIdBlockSequence[id] = NULL_RS_ID;
        }
        else {
            rsIdBlockSequence[id] = UNPACKED_RS_ID;
            if (unpackedRsIds == null) {
                unpackedRsIds = new HashMap<>();
            }
            unpackedRsIds.put(id, rsId);
        }
    }
}
