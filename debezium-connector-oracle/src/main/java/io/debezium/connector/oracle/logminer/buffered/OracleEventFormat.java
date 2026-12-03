/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.oracle.logminer.buffered;

import java.math.BigInteger;
import java.util.Arrays;

import io.debezium.connector.oracle.Scn;
import io.debezium.connector.oracle.logminer.buffered.packed.EventFormat;
import io.debezium.connector.oracle.logminer.buffered.packed.PackedTransaction;
import io.debezium.connector.oracle.logminer.buffered.packed.TableDictionary;
import io.debezium.connector.oracle.logminer.events.LogMinerRedoEvent;

/**
 * The {@link EventFormat} of the {@link LogMinerRedoEvent}s of one Oracle transaction.
 * <p>
 * The fields that {@link PartialRollbackFilter} reads are kept in {@link EventMetadataColumns}. Next to them,
 * also indexed by the event's position, the format keeps the SCN as a signed offset from the transaction's start
 * SCN and the change time. Everything else the event carries, which is mostly its redo SQL, is encoded by
 * {@link OraclePayloadCodec} into the payload.
 *
 * @author Chris Cranford
 */
public final class OracleEventFormat implements EventFormat<LogMinerRedoEvent> {

    private static final int INITIAL_CAPACITY = 8;

    private final EventMetadataColumns metadata;
    private final OraclePayloadCodec codec;
    private final int growthMax;

    // The SCN every event's SCN is stored relative to; the BigInteger form is only used when it does not fit a long
    private final long anchor;
    private final BigInteger anchorBig;

    private long[] scnDelta = new long[INITIAL_CAPACITY];
    private long[] changeTime = new long[INITIAL_CAPACITY];

    /**
     * @param anchor the transaction's start SCN, which the event SCNs are stored relative to
     * @param tables the dictionary that interns the events' tables, shared by the cache
     * @param codec the payload encoder, shared by the cache
     * @param growthMax the most positions the per-event arrays grow by at a time
     */
    public OracleEventFormat(Scn anchor, TableDictionary tables, OraclePayloadCodec codec, int growthMax) {
        this.metadata = new EventMetadataColumns(tables, INITIAL_CAPACITY, growthMax);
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
        final int id = metadata.append(event);
        if (id == scnDelta.length) {
            final int capacity = PackedTransaction.grownCapacity(scnDelta.length, id + 1, growthMax);
            scnDelta = Arrays.copyOf(scnDelta, capacity);
            changeTime = Arrays.copyOf(changeTime, capacity);
        }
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
        return OraclePayloadCodec.decode(payload, offset, length, metadata.eventType(position), metadata.isRollback(position), scn(position),
                metadata.tableId(position), metadata.rowId(position), metadata.rsId(position), changeTime[position], metadata.sequence(position));
    }

    /**
     * @return the fields {@link PartialRollbackFilter} reads
     */
    public EventMetadataColumns metadata() {
        return metadata;
    }

    private Scn scn(int id) {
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
