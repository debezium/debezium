/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.oracle.logminer.buffered.packed;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.function.IntPredicate;

/**
 * The events of one buffered transaction, stored without an object per event.
 * <p>
 * The {@link EventFormat} keeps the fields the connector reads while the transaction is open and encodes
 * everything else into a payload. The payloads of consecutive events share {@link PayloadChunk}s, and three
 * arrays, indexed by the event's position, say where each event's payload lies. The last chunk stays open on
 * the heap, and every sealed chunk is kept by the {@link ChunkStore}.
 * <p>
 * Events are appended, and a {@link #truncateTo truncation} only drops the latest ones, so a position never changes,
 * and {@link #forEach} rebuilds each event whose position a filter accepts, so a rejected event's payload is never
 * decoded.
 *
 * @param <E> the event type
 * @param <F> the event format type
 *
 * @author Chris Cranford
 */
public final class PackedTransaction<E, F extends EventFormat<E>> {

    private static final int INITIAL_CAPACITY = 8;
    private static final int INITIAL_CHUNK_SIZE = 1024;

    private final String transactionId;
    private final F format;
    private final ChunkStore store;
    private final int chunkSize;
    private final int growthMax;
    private final ChunkCompressor compressor;

    private int count;
    private int[] payloadChunk = new int[INITIAL_CAPACITY];
    private int[] payloadOffset = new int[INITIAL_CAPACITY];
    private int[] payloadLength = new int[INITIAL_CAPACITY];
    private final List<PayloadChunk> chunks = new ArrayList<>();

    /**
     * @param transactionId the transaction, which keys its chunks in the store
     * @param format the format of the transaction's events
     * @param store the store that keeps the sealed chunks, shared by the cache
     * @param chunkSize the capacity of a payload chunk in bytes
     * @param growthMax the most positions the per-event arrays grow by at a time
     * @param compressor the compressor applied when a chunk is sealed, or {@code null} to store chunks raw
     */
    PackedTransaction(String transactionId, F format, ChunkStore store, int chunkSize, int growthMax, ChunkCompressor compressor) {
        this.transactionId = transactionId;
        this.format = format;
        this.store = store;
        this.chunkSize = chunkSize;
        this.growthMax = growthMax;
        this.compressor = compressor;
    }

    /**
     * The capacity to grow per-event arrays to for {@code needed} positions: doubling until the step reaches
     * {@code growthMax}, then growing by {@code growthMax} each time.
     */
    public static int grownCapacity(int capacity, int needed, int growthMax) {
        return Math.max(needed, capacity + Math.min(capacity, growthMax));
    }

    /**
     * Appends an event.
     *
     * @return the event's position
     */
    int append(E event) {
        final int id = count;
        if (id == payloadChunk.length) {
            final int capacity = grownCapacity(payloadChunk.length, id + 1, growthMax);
            payloadChunk = Arrays.copyOf(payloadChunk, capacity);
            payloadOffset = Arrays.copyOf(payloadOffset, capacity);
            payloadLength = Arrays.copyOf(payloadLength, capacity);
        }

        final int length = format.append(event);
        final PayloadChunk chunk = writableChunk(length);
        payloadChunk[id] = chunks.size() - 1;
        payloadOffset[id] = chunk.append(format.buffer(), 0, length);
        payloadLength[id] = length;

        count++;
        return id;
    }

    /**
     * @return the number of events appended, which is the next event's position
     */
    int count() {
        return count;
    }

    /**
     * @return the format of the transaction's events
     */
    F format() {
        return format;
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
    E get(int id) {
        return format.read(id, chunks.get(payloadChunk[id]).open(), payloadOffset[id], payloadLength[id]);
    }

    /**
     * Rebuilds the events whose position the filter accepts, in order, until the predicate returns {@code false}.
     * A sealed chunk is restored once, when the first accepted event it holds is reached.
     */
    void forEach(IntPredicate positionFilter, InterruptiblePredicate<? super E> predicate) throws InterruptedException {
        int openChunk = -1;
        byte[] bytes = null;
        for (int id = 0; id < count; id++) {
            if (!positionFilter.test(id)) {
                continue;
            }

            if (payloadChunk[id] != openChunk) {
                openChunk = payloadChunk[id];
                bytes = chunks.get(openChunk).open();
            }

            if (!predicate.test(format.read(id, bytes, payloadOffset[id], payloadLength[id]))) {
                return;
            }
        }
    }

    /**
     * Drops the events from position {@code newCount} on, so that the next event appended is given position
     * {@code newCount}. The chunks after the one that holds the last kept event's payload are dropped, and removed
     * from the store when sealed. That chunk is open again and resumes right after the payload, read back from the
     * store first when it was sealed. A payload is never split across chunks, so the cut always falls between two
     * payloads.
     * <p>
     * The per-event arrays need no cleanup: their trailing slots are overwritten by the next appends.
     *
     * @param newCount the number of events to keep; a count at or above the number of events changes nothing
     */
    void truncateTo(int newCount) {
        if (newCount >= count) {
            return;
        }

        if (newCount == 0) {
            release();
        }
        else {
            final int lastKept = newCount - 1;
            final int keptChunk = payloadChunk[lastKept];
            final List<PayloadChunk> dropped = chunks.subList(keptChunk + 1, chunks.size());
            dropped.forEach(PayloadChunk::release);
            dropped.clear();
            chunks.get(keptChunk).resetTo(payloadOffset[lastKept] + payloadLength[lastKept]);
        }

        format.truncateTo(newCount);
        count = newCount;
    }

    /**
     * Removes the transaction's sealed chunks from the store.
     */
    void release() {
        chunks.forEach(PayloadChunk::release);
        chunks.clear();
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

    /**
     * A predicate that may be interrupted, applied to the events read back.
     *
     * @param <T> the type of the input
     */
    @FunctionalInterface
    public interface InterruptiblePredicate<T> {
        boolean test(T value) throws InterruptedException;
    }
}
