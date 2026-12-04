/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.oracle.logminer.buffered;

import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.IntPredicate;
import java.util.stream.Stream;

import io.debezium.connector.oracle.Scn;
import io.debezium.connector.oracle.logminer.events.LogMinerEvent;

/**
 * A cache implementation that stores transactions and their respective events.
 *
 * Rather than use something like {@link LogMinerCache}, using a specialized implementation that combines
 * two separate but related objects allows for better overall management and handling that can be tailored
 * specifically to each implementation as needed.
 *
 * @author Chris Cranford
 */
public interface LogMinerTransactionCache {
    /**
     * Get the transaction by transaction identifier.
     *
     * @param transactionId the transaction identifier, should not be {@code null}
     * @return the transaction instance if found, {@code null} if the lookup fails
     */
    Transaction getTransaction(String transactionId);

    /**
     * Get the transaction by identifier and remove it from the cache if it exists.
     *
     * This method only removes the transaction from the transaction cache, but it does
     * remove the events associated with the transaction.
     *
     * @param transactionId the transaction identifier, should not be {@code null}
     * @return the transaction instance if found, {@code null} if the lookup fails
     */
    Transaction getAndRemoveTransaction(String transactionId);

    /**
     * Adds the transaction to the cache.
     *
     * @param transaction the transaction to add, should not be {@code null}
     */
    void addTransaction(Transaction transaction);

    /**
     * Removes the specified transaction from the cache.
     *
     * @param transaction the transaction to be removed, should not be {@code null}
     */
    void removeTransaction(Transaction transaction);

    /**
     * Check whether the cache has a specific transaction by transaction identifier.
     *
     * @param transactionId the transaction identifier, should not be {@code null}
     * @return {@code true} if the transaction is cached, {@code false} if it is not cached
     */
    boolean containsTransaction(String transactionId);

    /**
     * Returns whether the transaction cache is empty.
     *
     * @return {@code true} if the cache is empty, {@code false} otherwise
     */
    boolean isEmpty();

    /**
     * Returns the number of cached transactions.
     *
     * @return the number of transactions currently cached
     */
    int getTransactionCount();

    /**
     * Returns the eldest transaction scn details in the cache.
     *
     * @return the eldest transaction scn details, an empty optional if cache is empty
     */
    Optional<ScnDetails> getEldestTransactionScnDetailsInCache();

    /**
     * Consume all transactions as a {@link Stream} that exist in the cache and return a
     * computed value based on the iteration.
     *
     * @param consumer the transaction stream consumer, should not be {@code null}
     * @return the computed result of the stream consumer function
     */
    <R> R streamTransactionsAndReturn(Function<Stream<Transaction>, R> consumer);

    /**
     * Apply a consumer to all transactions that exist in the cache.
     *
     * @param consumer the transaction stream consumer, should not be {@code null}
     */
    void transactions(Consumer<Stream<Transaction>> consumer);

    /**
     * Apply a predicate over all cached events associated with the specified transaction.
     * The events will be supplied in insertion order.
     *
     * @param transaction the transaction, should not be {@code null}
     * @param predicate the consumer, should not be {@code null}
     * @throws InterruptedException thrown if the thread is interrupted
     */
    void forEachEvent(Transaction transaction, InterruptiblePredicate<LogMinerEvent> predicate) throws InterruptedException;

    /**
     * Apply a predicate over the cached events associated with the specified transaction whose position
     * is accepted by the filter. The events will be supplied in insertion order, and an event whose
     * position is rejected is not read from the cache.
     *
     * @param transaction the transaction, should not be {@code null}
     * @param positionFilter accepts the zero-based insertion position of each event to supply, should not be {@code null}
     * @param predicate the consumer, should not be {@code null}
     * @throws InterruptedException thrown if the thread is interrupted
     */
    void forEachEventFiltered(Transaction transaction, IntPredicate positionFilter, InterruptiblePredicate<LogMinerEvent> predicate) throws InterruptedException;

    /**
     * Reads one event of a transaction.
     *
     * @param transaction the transaction, should not be {@code null}
     * @param eventKey the event key, which is the event's insertion position
     * @return the event, or {@code null} if the transaction has no event with the key
     */
    LogMinerEvent getTransactionEvent(Transaction transaction, int eventKey);

    /**
     * Returns the format of the transaction's events, whose fields {@link PartialRollbackFilter} resolves
     * the undone events from.
     *
     * @param transaction the transaction, should not be {@code null}
     * @return the format, or {@code null} if the transaction has no events
     */
    OracleEventFormat getEventFormat(Transaction transaction);

    /**
     * Add a transaction event to the cache.
     *
     * @param transaction the transaction, should not be {@code null}
     * @param eventKey the event key, should not be {@code null}
     * @param event the event, should not be {@code null}
     */
    void addTransactionEvent(Transaction transaction, int eventKey, LogMinerEvent event);

    /**
     * Returns whether any event added to the transaction is a rollback event, which undoes earlier
     * changes of the transaction when it rolls back to a savepoint.
     *
     * @param transaction the transaction, should not be {@code null}
     * @return {@code true} if the transaction has a rollback event, {@code false} otherwise
     */
    boolean hasRollbackEvents(Transaction transaction);

    /**
     * Removes all events for a given transaction.
     *
     * @param transaction the transaction, should not be {@code null}
     */
    void removeTransactionEvents(Transaction transaction);

    /**
     * Checks whether a specific transaction's event with the event key is cached.
     *
     * @param transaction the transaction, should not be {@code null}
     * @param eventKey the event's unique assigned id
     * @return {@code true} if the event is found, {@code false} otherwise
     */
    boolean containsTransactionEvent(Transaction transaction, int eventKey);

    /**
     * Get the number of events associated with a specific transaction.
     *
     * @param transaction the transaction, should not be {@code null}
     * @return the number of events for tha given transaction
     */
    int getTransactionEventCount(Transaction transaction);

    /**
     * Get the total number of events cached irrespective of transaction.
     *
     * @return the total number of cached events
     */
    int getTransactionEvents();

    /**
     * Abandon the specific transaction. An abandoned transaction will have all its events
     * and transaction details purged from the cache; however, a record of the transaction
     * identifier will be retained until explicitly removed.
     *
     * @param transaction the transaction to abandon, should not be {@code null}
     */
    void abandon(Transaction transaction);

    /**
     * Removes the specific transaction identifier from the abandoned transaction cache.
     *
     * @param transactionId the transaction identifier, should not be {@code null}
     */
    void removeAbandonedTransaction(String transactionId);

    /**
     * Check whether the specified transaction identifier is marked as abandoned.
     *
     * @param transactionId the transaction identifier, should not be {@code null}
     * @return {@code true} if the transaction is abandoned, {@code false} otherwise
     */
    boolean isAbandoned(String transactionId);

    /**
     * Records the given event as the most recently enqueued event for the specified transaction.
     *
     * @param transactionId the transaction identifier, should not be {@code null}
     * @param event the event to track, should not be {@code null}
     * @return the previously tracked event for the transaction, or {@code null} if there was none
     */
    LogMinerEvent putLastEnqueuedEvent(String transactionId, LogMinerEvent event);

    /**
     * Removes the tracked last enqueued event for the specified transaction. This should be done
     * whenever the transaction is removed from the cache, e.g. on commit, rollback, or abandonment.
     *
     * @param transactionId the transaction identifier, should not be {@code null}
     * @return the removed event, or {@code null} if none was tracked
     */
    LogMinerEvent removeLastEnqueuedEvent(String transactionId);

    /**
     * Clears the contents of the cache.
     */
    void clear();

    /**
     * Remembers a transaction that committed or rolled back, so that its rows are skipped when they are mined again.
     *
     * @param transactionId the transaction identifier
     * @param endScn the system change number at which the transaction committed or rolled back, should not be {@code null}
     */
    void markTransactionProcessed(String transactionId, Scn endScn);

    /**
     * Returns whether a transaction is remembered as having committed or rolled back. A transaction may be forgotten
     * early when the cap on remembered transactions is reached, which only costs buffering its rows again until its
     * commit or rollback is recognized.
     *
     * @param transactionId the transaction identifier
     * @return {@code true} if the transaction is remembered as processed, {@code false} otherwise
     */
    boolean isTransactionProcessed(String transactionId);

    /**
     * Forgets the processed transactions that committed or rolled back before the given system change number.
     *
     * @param scn the system change number, should not be {@code null}
     */
    void removeProcessedTransactionsBefore(Scn scn);

    /**
     * @return the number of processed transactions remembered
     */
    int getProcessedTransactionCount();

    /**
     * Starts a mining pass. Every transaction in the cache remembers its state at the start of the pass, so that
     * {@link #discardBatch()} can return it to that state; a transaction that the pass adds remembers nothing.
     */
    void beginBatch();

    /**
     * Ends a mining pass that read every row it was given; the pass can no longer be discarded.
     */
    void completeBatch();

    /**
     * Ends a mining pass that failed part-way, for example with {@code ORA-00310}, so that mining the same range again
     * rebuilds the transactions that are still in progress without duplicates. A transaction the pass added is removed
     * with its events. Every other transaction drops the events the pass added, its event counter returns to its value
     * at the start of the pass, and the event last enqueued for it is restored.
     * <p>
     * A transaction that the pass committed, rolled back or abandoned is left as it is, as are the processed and
     * abandoned transactions: the pass observed how those transactions ended, which mining the range again recognizes.
     * Partial rollbacks are resolved when a transaction commits, so nothing else has to be undone.
     *
     * @return the transactions the pass added, which were removed, or an empty list when no pass is in progress
     */
    List<Transaction> discardBatch();

    /**
     * Resets the transaction state as if it has no transaction events.
     *
     * @param transaction the transaction to reset, should not be {@code null}
     */
    void resetTransactionToStart(Transaction transaction);

    /**
     * Synchronizes the transaction state in heap with disk caches.
     *
     * @param transaction the transaction to synchronize, should not be {@code null}
     */
    void syncTransaction(Transaction transaction);

    /**
     * Provides details about a specific scn found in the cache.
     *
     * @param scn the Oracle system change number, should not be {@code null}
     * @param changeTime the system change time, should not be {@code null}
     */
    record ScnDetails(Scn scn, Instant changeTime) {
    }

    @FunctionalInterface
    interface InterruptiblePredicate<Transaction> {
        boolean test(Transaction t) throws InterruptedException;
    }
}
