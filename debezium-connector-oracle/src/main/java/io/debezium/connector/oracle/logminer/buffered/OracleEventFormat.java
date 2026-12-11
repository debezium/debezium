/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.oracle.logminer.buffered;

import java.math.BigInteger;
import java.util.Arrays;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;

import io.debezium.connector.oracle.Scn;
import io.debezium.connector.oracle.logminer.buffered.packed.EventFormat;
import io.debezium.connector.oracle.logminer.buffered.packed.PackedTransaction;
import io.debezium.connector.oracle.logminer.buffered.packed.TableDictionary;
import io.debezium.connector.oracle.logminer.events.EventType;
import io.debezium.connector.oracle.logminer.events.LogMinerRedoEvent;
import io.debezium.connector.oracle.logminer.events.RowIdCodec;
import io.debezium.connector.oracle.logminer.events.RsIdCodec;
import io.debezium.relational.TableId;

/**
 * The {@link EventFormat} of the {@link LogMinerRedoEvent}s of one Oracle transaction.
 * <p>
 * The fields of each event are kept in one primitive array per field, indexed by the event's position in the
 * transaction: the event type with the rollback flag, the row id and rs id in their packed forms, the table as
 * a number from a {@link TableDictionary}, the transaction sequence, the SCN as a signed offset from the
 * transaction's start SCN, and the change time. These are about 55 bytes per event, without an object per event,
 * and they are what {@link PartialRollbackFilter} reads. Everything else the event carries, which is mostly its
 * redo SQL, is encoded by {@link OraclePayloadCodec} into the payload.
 * <p>
 * Positions are appended, and a truncation only drops the latest ones, so an event's position never changes. The
 * arrays double until a growth step reaches the configured cap and grow by the cap from then on.
 *
 * @author Chris Cranford
 */
public final class OracleEventFormat implements EventFormat<LogMinerRedoEvent> {

    private static final int INITIAL_CAPACITY = 8;
    private static final byte ROLLBACK_FLAG = (byte) 0x80;
    private static final long NULL_RS_ID = -1L;
    private static final long UNPACKED_RS_ID = -2L;
    private static final EventType[] EVENT_TYPES = EventType.values();

    private final TableDictionary tables;
    private final OraclePayloadCodec codec;
    private final int growthMax;

    // The SCN every event's SCN is stored relative to; the BigInteger form is only used when it does not fit a long
    private final long anchor;
    private final BigInteger anchorBig;

    private int count;
    private byte[] type = new byte[INITIAL_CAPACITY];
    private long[] rowIdHigh = new long[INITIAL_CAPACITY];
    private long[] rowIdLow = new long[INITIAL_CAPACITY];
    private long[] rsIdBlockSequence = new long[INITIAL_CAPACITY];
    private short[] rsIdOffset = new short[INITIAL_CAPACITY];
    private int[] table = new int[INITIAL_CAPACITY];
    private long[] sequence = new long[INITIAL_CAPACITY];
    private long[] scnDelta = new long[INITIAL_CAPACITY];
    private long[] changeTime = new long[INITIAL_CAPACITY];

    // Only an rs id that is not in the packed form is kept as a string, keyed by event position
    private Map<Integer, String> unpackedRsIds;

    /**
     * @param anchor the transaction's start SCN, which the event SCNs are stored relative to
     * @param tables the dictionary that interns the events' tables, shared by the cache
     * @param codec the payload encoder, shared by the cache
     * @param growthMax the most positions the per-event arrays grow by at a time
     */
    public OracleEventFormat(Scn anchor, TableDictionary tables, OraclePayloadCodec codec, int growthMax) {
        this.tables = tables;
        this.codec = codec;
        this.growthMax = growthMax;
        final BigInteger start = anchor == null || anchor.isNull() ? BigInteger.ZERO : anchor.asBigInteger();
        if (start.bitLength() < 64) {
            this.anchor = start.longValue();
            this.anchorBig = null;
        }
        else {
            this.anchor = 0L;
            this.anchorBig = start;
        }
    }

    @Override
    public int append(LogMinerRedoEvent event) {
        if (count == type.length) {
            grow();
        }

        final int id = count++;
        type[id] = (byte) (event.getEventType().ordinal() | (event.isRollbackFlag() ? ROLLBACK_FLAG : 0));
        rowIdHigh[id] = event.getRowId().high();
        rowIdLow[id] = event.getRowId().low();
        storeRsId(id, event.getRsId());
        table[id] = tables.intern(event.getTableId());
        sequence[id] = event.getTransactionSequence();
        scnDelta[id] = packScn(event.getScn());
        changeTime[id] = event.getChangeTime().toEpochMilli();

        return codec.encode(event);
    }

    @Override
    public byte[] buffer() {
        return codec.buffer();
    }

    @Override
    public LogMinerRedoEvent read(int position, byte[] payload, int offset, int length) {
        return OraclePayloadCodec.decode(payload, offset, length, eventType(position), isRollback(position), scn(position), tableId(position),
                rowId(position), rsId(position), changeTime[position], sequence[position]);
    }

    @Override
    public void truncateTo(int newCount) {
        if (newCount >= count) {
            return;
        }

        // The trailing slots of the arrays are overwritten by the next appends
        count = newCount;
        if (unpackedRsIds != null) {
            unpackedRsIds.keySet().removeIf(id -> id >= newCount);
        }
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

    /**
     * @return a hash of the event's row id, equal for the events that {@link #sameRowId} holds for
     */
    public int rowIdHash(int id) {
        final long hash = (rowIdHigh[id] ^ Long.rotateLeft(rowIdLow[id], 32)) * 0x9E3779B97F4A7C15L;
        return (int) (hash >>> 32);
    }

    public boolean hasEmptyRowId(int id) {
        return rowIdHigh[id] == RowIdCodec.EMPTY_ROW_ID.high() && rowIdLow[id] == RowIdCodec.EMPTY_ROW_ID.low();
    }

    /**
     * @return whether the event's row id has no row location, which includes an empty row id
     */
    public boolean hasEmptyRowLocation(int id) {
        return RowIdCodec.hasEmptyRowLocation(rowIdHigh[id], rowIdLow[id]);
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

    /**
     * @return whether the event has an RS_ID, without decoding it
     */
    public boolean hasRsId(int id) {
        return rsIdBlockSequence[id] != NULL_RS_ID;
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

    private void grow() {
        final int capacity = PackedTransaction.grownCapacity(type.length, count + 1, growthMax);
        type = Arrays.copyOf(type, capacity);
        rowIdHigh = Arrays.copyOf(rowIdHigh, capacity);
        rowIdLow = Arrays.copyOf(rowIdLow, capacity);
        rsIdBlockSequence = Arrays.copyOf(rsIdBlockSequence, capacity);
        rsIdOffset = Arrays.copyOf(rsIdOffset, capacity);
        table = Arrays.copyOf(table, capacity);
        sequence = Arrays.copyOf(sequence, capacity);
        scnDelta = Arrays.copyOf(scnDelta, capacity);
        changeTime = Arrays.copyOf(changeTime, capacity);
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

    Scn scn(int id) {
        final long delta = scnDelta[id];
        if (anchorBig == null) {
            final long value = anchor + delta;
            if (((anchor ^ value) & (delta ^ value)) >= 0) {
                return Scn.valueOf(value);
            }
            return new Scn(BigInteger.valueOf(anchor).add(BigInteger.valueOf(delta)));
        }
        return new Scn(anchorBig.add(BigInteger.valueOf(delta)));
    }

    private long packScn(Scn scn) {
        final BigInteger value = scn.asBigInteger();
        if (value == null) {
            throw new IllegalArgumentException("A stored event must have an SCN");
        }
        if (anchorBig == null && value.bitLength() < 64) {
            return Math.subtractExact(value.longValue(), anchor);
        }
        // Only reached for SCNs beyond 63 bits; longValueExact fails only when the span itself exceeds 63 bits
        return value.subtract(anchorBig == null ? BigInteger.valueOf(anchor) : anchorBig).longValueExact();
    }
}
