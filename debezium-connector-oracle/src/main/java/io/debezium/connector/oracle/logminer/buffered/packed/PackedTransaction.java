/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.oracle.logminer.buffered.packed;

import java.math.BigInteger;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.function.IntPredicate;

import io.debezium.connector.oracle.Scn;
import io.debezium.connector.oracle.logminer.buffered.EventMetadataColumns;
import io.debezium.connector.oracle.logminer.buffered.LogMinerTransactionCache.InterruptiblePredicate;
import io.debezium.connector.oracle.logminer.buffered.PartialRollbackFilter;
import io.debezium.connector.oracle.logminer.buffered.TableDictionary;
import io.debezium.connector.oracle.logminer.events.LogMinerRedoEvent;

/**
 * The events of one transaction in the heap buffer, stored without an object per event.
 * <p>
 * The fields that {@link PartialRollbackFilter} reads are kept in {@link EventMetadataColumns}, filled as events
 * are appended. Next to them, also indexed by the event's position, this store keeps the SCN as a signed offset
 * from the transaction's start SCN and the change time. Everything else the event carries, which is mostly its
 * redo SQL, is encoded by {@link OraclePayloadCodec} into {@link PayloadChunk}s shared by consecutive events, and
 * three more arrays say where each event's payload lies. The last chunk stays open on the heap, and every
 * sealed chunk is kept by the {@link ChunkStore}.
 * <p>
 * Events are only ever appended, so a position never changes, and {@link #forEach} rebuilds the full
 * {@link LogMinerRedoEvent} of each event whose position a filter accepts, so a rejected event's payload is
 * never decoded.
 *
 * @author Chris Cranford
 */
final class PackedTransaction {

    private static final int INITIAL_CAPACITY = 8;
    private static final int INITIAL_CHUNK_SIZE = 1024;

    private final String transactionId;
    private final EventMetadataColumns metadata;
    private final OraclePayloadCodec codec;
    private final ChunkStore store;
    private final int chunkSize;
    private final int growthMax;
    private final ChunkCompressor compressor;

    // The SCN every event's SCN is stored relative to; the BigInteger form is only used when it does not fit a long
    private final long anchor;
    private final BigInteger anchorBig;

    private long[] scnDelta = new long[INITIAL_CAPACITY];
    private long[] changeTime = new long[INITIAL_CAPACITY];
    private int[] payloadChunk = new int[INITIAL_CAPACITY];
    private int[] payloadOffset = new int[INITIAL_CAPACITY];
    private int[] payloadLength = new int[INITIAL_CAPACITY];
    private final List<PayloadChunk> chunks = new ArrayList<>();

    /**
     * @param transactionId the transaction, which keys its chunks in the store
     * @param anchor the transaction's start SCN, which the event SCNs are stored relative to
     * @param tables the dictionary that interns the events' tables, shared by the cache
     * @param codec the payload encoder, shared by the cache
     * @param store the store that keeps the sealed chunks, shared by the cache
     * @param chunkSize the capacity of a payload chunk in bytes
     * @param growthMax the most positions the per-event arrays grow by at a time
     * @param compressor the compressor applied when a chunk is sealed, or {@code null} to store chunks raw
     */
    PackedTransaction(String transactionId, Scn anchor, TableDictionary tables, OraclePayloadCodec codec, ChunkStore store, int chunkSize,
                      int growthMax, ChunkCompressor compressor) {
        this.transactionId = transactionId;
        this.metadata = new EventMetadataColumns(tables, INITIAL_CAPACITY, growthMax);
        this.codec = codec;
        this.store = store;
        this.chunkSize = chunkSize;
        this.growthMax = growthMax;
        this.compressor = compressor;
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

    /**
     * Appends an event.
     *
     * @return the event's position
     */
    int append(LogMinerRedoEvent event) {
        final int id = metadata.append(event);
        if (id == scnDelta.length) {
            final int capacity = Math.max(id + 1, scnDelta.length + Math.min(scnDelta.length, growthMax));
            scnDelta = Arrays.copyOf(scnDelta, capacity);
            changeTime = Arrays.copyOf(changeTime, capacity);
            payloadChunk = Arrays.copyOf(payloadChunk, capacity);
            payloadOffset = Arrays.copyOf(payloadOffset, capacity);
            payloadLength = Arrays.copyOf(payloadLength, capacity);
        }
        scnDelta[id] = packScn(event.getScn());
        changeTime[id] = event.getChangeTime().toEpochMilli();

        final int length = codec.encode(event);
        final PayloadChunk chunk = writableChunk(length);
        payloadChunk[id] = chunks.size() - 1;
        payloadOffset[id] = chunk.append(codec.buffer(), 0, length);
        payloadLength[id] = length;
        return id;
    }

    /**
     * @return the number of events appended, which is the next event's position
     */
    int count() {
        return metadata.count();
    }

    /**
     * @return the fields {@link PartialRollbackFilter} reads
     */
    EventMetadataColumns metadata() {
        return metadata;
    }

    int chunkCount() {
        return chunks.size();
    }

    boolean isChunkSealed(int chunk) {
        return chunks.get(chunk).isSealed();
    }

    /**
     * Rebuilds one event, reading its chunk on its own; reads of many events go through {@link #forEach}.
     */
    LogMinerRedoEvent get(int id) {
        return materialize(id, chunks.get(payloadChunk[id]).open());
    }

    /**
     * Rebuilds the events whose position the filter accepts, in order, until the predicate returns {@code false}.
     * A sealed chunk is restored once, when the first accepted event it holds is reached.
     */
    void forEach(IntPredicate positionFilter, InterruptiblePredicate<? super LogMinerRedoEvent> predicate) throws InterruptedException {
        int openChunk = -1;
        byte[] bytes = null;
        for (int id = 0; id < count(); id++) {
            if (!positionFilter.test(id)) {
                continue;
            }
            if (payloadChunk[id] != openChunk) {
                openChunk = payloadChunk[id];
                bytes = chunks.get(openChunk).open();
            }
            if (!predicate.test(materialize(id, bytes))) {
                return;
            }
        }
    }

    /**
     * Removes the transaction's sealed chunks from the store.
     */
    void release() {
        chunks.forEach(PayloadChunk::release);
        chunks.clear();
    }

    private LogMinerRedoEvent materialize(int id, byte[] chunkBytes) {
        return OraclePayloadCodec.decode(chunkBytes, payloadOffset[id], payloadLength[id], metadata.eventType(id), metadata.isRollback(id), scn(id),
                metadata.tableId(id), metadata.rowId(id), metadata.rsId(id), changeTime[id], metadata.sequence(id));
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

    private PayloadChunk writableChunk(int bytes) {
        if (chunks.isEmpty() || !chunks.get(chunks.size() - 1).fits(bytes)) {
            if (!chunks.isEmpty()) {
                chunks.get(chunks.size() - 1).seal();
            }
            // A payload larger than a chunk gets a chunk of its own, sized to fit
            chunks.add(new PayloadChunk(transactionId + "-" + chunks.size(), Math.max(chunkSize, bytes), Math.max(INITIAL_CHUNK_SIZE, bytes), store,
                    compressor));
        }
        return chunks.get(chunks.size() - 1);
    }
}
