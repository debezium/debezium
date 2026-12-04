/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.oracle.logminer.buffered.packed;

import java.util.HashMap;
import java.util.Map;
import java.util.function.IntPredicate;
import java.util.function.Supplier;

import io.debezium.connector.oracle.logminer.buffered.packed.PackedTransaction.InterruptiblePredicate;

/**
 * The events of buffered transactions, each transaction kept in a {@link PackedTransaction}, keyed by the
 * transaction id. The cache shares one {@link ChunkStore} and one chunk configuration across its transactions;
 * the {@link EventFormat} of each transaction is supplied by the connector when the transaction's first event
 * is appended.
 * <p>
 * This class, like the rest of its package, does not depend on any connector, so that it can serve any
 * connector that buffers the events of open transactions.
 *
 * @param <E> the event type
 * @param <F> the event format type
 *
 * @author Chris Cranford
 */
public final class PackedTransactionCache<E, F extends EventFormat<E>> {

    private final Map<String, PackedTransaction<E, F>> transactions = new HashMap<>();
    private final ChunkStore store;
    private final int chunkSize;
    private final int growthMax;
    private final ChunkCompressor compressor;

    /**
     * @param store the store that keeps the sealed payload chunks
     * @param chunkSize the capacity of a payload chunk in bytes
     * @param growthMax the most positions a transaction's per-event arrays grow by at a time
     * @param compression whether a payload chunk is compressed when it is sealed
     */
    public PackedTransactionCache(ChunkStore store, int chunkSize, int growthMax, boolean compression) {
        this.store = store;
        this.chunkSize = chunkSize;
        this.growthMax = growthMax;
        this.compressor = compression ? ChunkCompressor.lz4() : null;
    }

    /**
     * @return the most positions a transaction's per-event arrays grow by at a time, for formats that keep arrays
     */
    public int getGrowthMax() {
        return growthMax;
    }

    /**
     * Appends an event to its transaction.
     *
     * @param transactionId the transaction, should not be {@code null}
     * @param formatSupplier supplies the transaction's format when this is its first event
     * @param event the event, should not be {@code null}
     * @return the event's position in the transaction
     */
    public int append(String transactionId, Supplier<F> formatSupplier, E event) {
        return transactions.computeIfAbsent(transactionId,
                id -> new PackedTransaction<>(id, formatSupplier.get(), store, chunkSize, growthMax, compressor))
                .append(event);
    }

    /**
     * @return the number of events of the transaction, {@code 0} when it has none
     */
    public int count(String transactionId) {
        final PackedTransaction<E, F> transaction = transactions.get(transactionId);
        return transaction == null ? 0 : transaction.count();
    }

    /**
     * @return the format of the transaction's events, or {@code null} when it has none
     */
    public F format(String transactionId) {
        final PackedTransaction<E, F> transaction = transactions.get(transactionId);
        return transaction == null ? null : transaction.format();
    }

    /**
     * @return the event at the position, or {@code null} when the transaction has no such event
     */
    public E get(String transactionId, int position) {
        final PackedTransaction<E, F> transaction = transactions.get(transactionId);
        return transaction == null || position >= transaction.count() ? null : transaction.get(position);
    }

    /**
     * Reads the events of the transaction whose position the filter accepts, in order, until the predicate
     * returns {@code false}.
     */
    public void forEach(String transactionId, IntPredicate positionFilter, InterruptiblePredicate<? super E> predicate) throws InterruptedException {
        final PackedTransaction<E, F> transaction = transactions.get(transactionId);
        if (transaction != null) {
            transaction.forEach(positionFilter, predicate);
        }
    }

    /**
     * Drops the events of the transaction from position {@code count} on. Truncating to {@code 0} removes the
     * transaction, including its format, as if it never had an event.
     *
     * @param transactionId the transaction, should not be {@code null}
     * @param count the number of events to keep
     * @return the number of events dropped
     */
    public int truncateTo(String transactionId, int count) {
        final PackedTransaction<E, F> transaction = transactions.get(transactionId);
        if (transaction == null || count >= transaction.count()) {
            return 0;
        }

        if (count == 0) {
            return remove(transactionId);
        }

        final int dropped = transaction.count() - count;
        transaction.truncateTo(count);
        return dropped;
    }

    /**
     * Removes the transaction's events, including its sealed chunks from the store.
     *
     * @return the number of events removed
     */
    public int remove(String transactionId) {
        final PackedTransaction<E, F> transaction = transactions.remove(transactionId);
        if (transaction == null) {
            return 0;
        }
        transaction.release();
        return transaction.count();
    }

    /**
     * Removes every transaction and clears the store.
     */
    public void clear() {
        transactions.clear();
        store.clear();
    }
}
