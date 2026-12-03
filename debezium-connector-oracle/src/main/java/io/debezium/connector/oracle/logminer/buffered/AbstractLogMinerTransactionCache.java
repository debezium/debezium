/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.oracle.logminer.buffered;

import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import io.debezium.connector.oracle.logminer.events.LogMinerEvent;

/**
 * An abstract implementation of {@link LogMinerTransactionCache}.
 *
 * @param <T> the transaction type
 *
 * @author Chris Cranford
 */
public abstract class AbstractLogMinerTransactionCache<T extends Transaction> implements LogMinerTransactionCache<T> {

    private final Set<String> abandonedTransactions = new HashSet<>();
    private final Map<String, LogMinerEvent> lastEnqueuedEventByTransactionId = new HashMap<>();
    // Transactions with a rollback row, the only ones whose events need the undo pass at commit time
    private final Set<String> transactionsWithRollbacks = new HashSet<>();

    // Running total of the events cached across all transactions, maintained by the implementations
    // so that it does not have to be computed by iterating all transactions on every enqueued event
    protected int transactionEvents;

    @Override
    public int getTransactionEvents() {
        return transactionEvents;
    }

    @Override
    public void addTransactionEvent(T transaction, int eventKey, LogMinerEvent event) {
        if (event.isRollbackFlag()) {
            transactionsWithRollbacks.add(transaction.getTransactionId());
        }
    }

    @Override
    public boolean hasRollbackEvents(T transaction) {
        return transactionsWithRollbacks.contains(transaction.getTransactionId());
    }

    @Override
    public void removeTransactionEvents(T transaction) {
        transactionsWithRollbacks.remove(transaction.getTransactionId());
    }

    @Override
    public void clear() {
        transactionsWithRollbacks.clear();
    }

    @Override
    public void abandon(T transaction) {
        abandonedTransactions.add(transaction.getTransactionId());
    }

    @Override
    public void removeAbandonedTransaction(String transactionId) {
        abandonedTransactions.remove(transactionId);
    }

    @Override
    public boolean isAbandoned(String transactionId) {
        return abandonedTransactions.contains(transactionId);
    }

    @Override
    public LogMinerEvent putLastEnqueuedEvent(String transactionId, LogMinerEvent event) {
        return lastEnqueuedEventByTransactionId.put(transactionId, event);
    }

    @Override
    public LogMinerEvent removeLastEnqueuedEvent(String transactionId) {
        return lastEnqueuedEventByTransactionId.remove(transactionId);
    }

    @Override
    public void resetTransactionToStart(T transaction) {
        transaction.start();
    }

    @Override
    public Optional<ScnDetails> getEldestTransactionScnDetailsInCache() {
        // Returning the eldest transaction would be misleading here because each cache implementation may not
        // be able to guarantee that the transactions are returned in chronological order. So instead, the
        // cache can only provide SCN details, which for multiple eldest transactions may be the same.
        return streamTransactionsAndReturn(stream -> stream.min(this::compareTransactionScnDetails)
                .map(transaction -> new ScnDetails(transaction.getStartScn(), transaction.getChangeTime())));
    }

    protected int compareTransactionScnDetails(T first, T second) {
        int scnComparison = first.getStartScn().compareTo(second.getStartScn());
        if (scnComparison != 0) {
            return scnComparison;
        }
        return first.getChangeTime().compareTo(second.getChangeTime());
    }

    /**
     * An event record used to map event-id and event.
     *
     * @param eventId the event's unique identifier
     * @param event the event object
     */
    public record LogMinerEventEntry(int eventId, LogMinerEvent event) {
    }
}
