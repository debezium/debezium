/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.oracle.logminer.buffered;

import java.util.Arrays;
import java.util.Objects;

import io.debezium.connector.oracle.logminer.events.EventType;
import io.debezium.connector.oracle.logminer.events.LogMinerEvent;
import io.debezium.connector.oracle.logminer.events.RowIdCodec;
import io.debezium.relational.TableId;

/**
 * The fields of a transaction's events that {@link PartialRollbackFilter} reads, kept in one array per field
 * and indexed by the event's position in the transaction: the event type with the rollback flag, the row id
 * in its packed form, the rs id, the table and the transaction sequence.
 *
 * @author Chris Cranford
 */
public final class EventMetadataColumns {

    private static final int MIN_CAPACITY = 8;
    private static final byte ROLLBACK_FLAG = (byte) 0x80;
    private static final EventType[] EVENT_TYPES = EventType.values();

    private int count;
    private byte[] type;
    private long[] rowIdHigh;
    private long[] rowIdLow;
    private String[] rsId;
    private TableId[] table;
    private long[] sequence;

    /**
     * @param expectedCount the number of events expected, used to size the arrays
     */
    public EventMetadataColumns(int expectedCount) {
        final int capacity = Math.max(MIN_CAPACITY, expectedCount);
        type = new byte[capacity];
        rowIdHigh = new long[capacity];
        rowIdLow = new long[capacity];
        rsId = new String[capacity];
        table = new TableId[capacity];
        sequence = new long[capacity];
    }

    /**
     * Appends an event's fields.
     *
     * @param event the event, should not be {@code null}
     * @return the event's position
     */
    public int append(LogMinerEvent event) {
        if (count == type.length) {
            final int capacity = type.length * 2;
            type = Arrays.copyOf(type, capacity);
            rowIdHigh = Arrays.copyOf(rowIdHigh, capacity);
            rowIdLow = Arrays.copyOf(rowIdLow, capacity);
            rsId = Arrays.copyOf(rsId, capacity);
            table = Arrays.copyOf(table, capacity);
            sequence = Arrays.copyOf(sequence, capacity);
        }

        final int id = count++;
        type[id] = (byte) (event.getEventType().ordinal() | (event.isRollbackFlag() ? ROLLBACK_FLAG : 0));
        rowIdHigh[id] = event.getRowId().high();
        rowIdLow[id] = event.getRowId().low();
        rsId[id] = event.getRsId();
        table[id] = event.getTableId();
        sequence[id] = event.getTransactionSequence();
        return id;
    }

    /**
     * @return the number of positions
     */
    public int count() {
        return count;
    }

    public EventType eventType(int id) {
        return EVENT_TYPES[type[id] & 0x7F];
    }

    public boolean isRollback(int id) {
        return (type[id] & ROLLBACK_FLAG) != 0;
    }

    public TableId tableId(int id) {
        return table[id];
    }

    public boolean sameTable(int first, int second) {
        return Objects.equals(table[first], table[second]);
    }

    public boolean sameRowId(int first, int second) {
        return rowIdHigh[first] == rowIdHigh[second] && rowIdLow[first] == rowIdLow[second];
    }

    public boolean hasEmptyRowId(int id) {
        return rowIdHigh[id] == RowIdCodec.EMPTY_ROW_ID.high() && rowIdLow[id] == RowIdCodec.EMPTY_ROW_ID.low();
    }

    public String rowIdAsString(int id) {
        return RowIdCodec.decode(new RowIdCodec.Packed(rowIdHigh[id], rowIdLow[id]));
    }

    public boolean sameRsId(int first, int second) {
        return Objects.equals(rsId[first], rsId[second]);
    }

    public String rsId(int id) {
        return rsId[id];
    }

    public long sequence(int id) {
        return sequence[id];
    }
}
