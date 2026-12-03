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

import io.debezium.connector.oracle.Scn;
import io.debezium.connector.oracle.logminer.events.LogMinerEvent;

/**
 * An abstract implementation of {@link LogMinerTransactionCache}.
 *
 * @author Chris Cranford
 */
public abstract class AbstractLogMinerTransactionCache implements LogMinerTransactionCache {

    private final Set<String> abandonedTransactions = new HashSet<>();
    private final Map<String, LogMinerEvent> lastEnqueuedEventByTransactionId = new HashMap<>();
    // Transactions with a rollback row, the only ones whose events need the undo pass at commit time
    private final Set<String> transactionsWithRollbacks = new HashSet<>();
    private final ProcessedTransactions processedTransactions;

    // Running total of the events cached across all transactions, maintained by the implementations
    // so that it does not have to be computed by iterating all transactions on every enqueued event
    protected int transactionEvents;

    /**
     * @param processedTransactionsMax the most recently processed transactions to remember, {@code 0} for no cap
     */
    protected AbstractLogMinerTransactionCache(int processedTransactionsMax) {
        this.processedTransactions = new ProcessedTransactions(processedTransactionsMax);
    }

    @Override
    public int getTransactionEvents() {
        return transactionEvents;
    }

    @Override
    public void addTransactionEvent(Transaction transaction, int eventKey, LogMinerEvent event) {
        if (event.isRollbackFlag()) {
            transactionsWithRollbacks.add(transaction.getTransactionId());
        }
    }

    @Override
    public boolean hasRollbackEvents(Transaction transaction) {
        return transactionsWithRollbacks.contains(transaction.getTransactionId());
    }

    @Override
    public EventMetadataColumns getEventMetadata(Transaction transaction) {
        return null;
    }

    @Override
    public void removeTransactionEvents(Transaction transaction) {
        transactionsWithRollbacks.remove(transaction.getTransactionId());
    }

    @Override
    public void clear() {
        transactionsWithRollbacks.clear();
        processedTransactions.clear();
    }

    @Override
    public void markTransactionProcessed(String transactionId, Scn endScn) {
        processedTransactions.add(transactionId, endScn);
    }

    @Override
    public boolean isTransactionProcessed(String transactionId) {
        return processedTransactions.contains(transactionId);
    }

    @Override
    public void removeProcessedTransactionsBefore(Scn scn) {
        processedTransactions.removeBefore(scn);
    }

    @Override
    public int getProcessedTransactionCount() {
        return processedTransactions.size();
    }

    @Override
    public void abandon(Transaction transaction) {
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
    public void resetTransactionToStart(Transaction transaction) {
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

    protected int compareTransactionScnDetails(Transaction first, Transaction second) {
        int scnComparison = first.getStartScn().compareTo(second.getStartScn());
        if (scnComparison != 0) {
            return scnComparison;
        }
        return first.getChangeTime().compareTo(second.getChangeTime());
    }
}
