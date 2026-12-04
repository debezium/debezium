/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.oracle.logminer.buffered.memory;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.ListIterator;
import java.util.Map;
import java.util.Optional;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.stream.Stream;

import io.debezium.connector.oracle.Scn;
import io.debezium.connector.oracle.logminer.buffered.AbstractLogMinerTransactionCache;
import io.debezium.connector.oracle.logminer.buffered.LogMinerTransactionCache;
import io.debezium.connector.oracle.logminer.events.LogMinerEvent;
import io.debezium.connector.oracle.logminer.events.RollbackToSavepointEvent;
import io.debezium.connector.oracle.logminer.events.TruncateEvent;

/**
 * A concrete implementation of the {@link LogMinerTransactionCache} that stores transactions and events
 * in the JVM heap for fast access and management.
 *
 * @author Chris Cranford
 */
public class MemoryLogMinerTransactionCache extends AbstractLogMinerTransactionCache<MemoryTransaction> {

    private final Map<String, MemoryTransaction> transactionsByTransactionId = new HashMap<>();
    private final Map<String, List<LogMinerEventEntry>> eventsByTransactionId = new HashMap<>();

    @Override
    public MemoryTransaction getTransaction(String transactionId) {
        return transactionsByTransactionId.get(transactionId);
    }

    @Override
    public void addTransaction(MemoryTransaction transaction) {
        transactionsByTransactionId.put(transaction.getTransactionId(), transaction);
    }

    @Override
    public void removeTransaction(MemoryTransaction transaction) {
        transactionsByTransactionId.remove(transaction.getTransactionId());
    }

    @Override
    public boolean containsTransaction(String transactionId) {
        return transactionsByTransactionId.containsKey(transactionId);
    }

    @Override
    public boolean isEmpty() {
        return transactionsByTransactionId.isEmpty();
    }

    @Override
    public int getTransactionCount() {
        return transactionsByTransactionId.size();
    }

    @Override
    public <R> R streamTransactionsAndReturn(Function<Stream<MemoryTransaction>, R> consumer) {
        return consumer.apply(transactionsByTransactionId.values().stream());
    }

    @Override
    public void transactions(Consumer<Stream<MemoryTransaction>> consumer) {
        consumer.accept(transactionsByTransactionId.values().stream());
    }

    @Override
    public void eventKeys(Consumer<Stream<String>> consumer) {
        consumer.accept(eventsByTransactionId.entrySet().stream()
                .flatMap(entry -> {
                    String outerKey = entry.getKey();
                    return entry.getValue().stream().map(LogMinerEventEntry::eventId).map(key -> outerKey + "-" + key);
                }));
    }

    @Override
    public void forEachEvent(MemoryTransaction transaction, InterruptiblePredicate<LogMinerEvent> predicate) throws InterruptedException {
        final var events = eventsByTransactionId.get(transaction.getTransactionId());
        if (events != null) {
            for (LogMinerEventEntry entry : events) {
                if (!predicate.test(entry.event())) {
                    break;
                }
            }
        }
    }

    @Override
    public MemoryTransaction getAndRemoveTransaction(String transactionId) {
        return transactionsByTransactionId.remove(transactionId);
    }

    @Override
    public void addTransactionEvent(MemoryTransaction transaction, int eventKey, LogMinerEvent event) {
        List<LogMinerEventEntry> entries = eventsByTransactionId.computeIfAbsent(transaction.getTransactionId(), (id) -> new ArrayList<>());
        entries.add(new LogMinerEventEntry(eventKey, event));
        transactionEvents++;

        if (event instanceof RollbackToSavepointEvent) {
            ListIterator<LogMinerEventEntry> it = entries.listIterator(entries.size());
            LogMinerEventEntryRange range = findRolledBackRange(transaction.getTransactionId(), reverseIterator(it));
            if (range != null) {
                while (it.hasNext()) {
                    if (it.next() == range.start()) {
                        it.previous();
                        break;
                    }
                }
                while (it.hasNext()) {
                    LogMinerEventEntry entry = it.next();
                    if (entry == range.end()) {
                        break;
                    }
                    it.remove();
                    transactionEvents--;
                }
            }
        }
    }

    private Iterator<LogMinerEventEntry> reverseIterator(ListIterator<LogMinerEventEntry> it) {
        return new Iterator<>() {
            @Override
            public boolean hasNext() {
                return it.hasPrevious();
            }

            @Override
            public LogMinerEventEntry next() {
                return it.previous();
            }
        };
    }

    @Override
    public void removeTransactionEvents(MemoryTransaction transaction) {
        final List<LogMinerEventEntry> entries = eventsByTransactionId.remove(transaction.getTransactionId());
        if (entries != null) {
            transactionEvents -= entries.size();
        }
    }

    @Override
    public boolean containsTransactionEvent(MemoryTransaction transaction, int eventKey) {
        // Uses the highest event key ever assigned rather than checking for presence directly
        // since a partial rollback may have removed the event's entry from the cache.
        List<LogMinerEventEntry> entries = eventsByTransactionId.get(transaction.getTransactionId());
        return entries != null && !entries.isEmpty() && entries.get(entries.size() - 1).eventId() >= eventKey;
    }

    @Override
    public int getTransactionEventCount(MemoryTransaction transaction) {
        final var events = eventsByTransactionId.get(transaction.getTransactionId());
        if (events != null) {
            return events.size();
        }
        return 0;
    }

    @Override
    public void clear() {
        transactionsByTransactionId.clear();
        eventsByTransactionId.clear();
        transactionEvents = 0;
    }

    @Override
    public Optional<ScnDetails> getEldestTransactionScnDetailsInCache() {
        // Called for every commit, so a plain loop over the transactions is used rather than a stream
        MemoryTransaction eldest = null;
        for (MemoryTransaction transaction : transactionsByTransactionId.values()) {
            if (eldest == null || compareTransactionScnDetails(transaction, eldest) < 0) {
                eldest = transaction;
            }
        }
        return eldest == null ? Optional.empty() : Optional.of(new ScnDetails(eldest.getStartScn(), eldest.getChangeTime()));
    }

    @Override
    public void resetTransactionEventsFromScn(MemoryTransaction transaction, Scn fromScn) {
        removeLastEnqueuedEvent(transaction.getTransactionId());
        final List<LogMinerEventEntry> entries = eventsByTransactionId.get(transaction.getTransactionId());
        if (entries == null || entries.isEmpty()) {
            if (transaction.getStartScn().compareTo(fromScn) >= 0) {
                resetTransactionToStart(transaction);
            }
            return;
        }

        final boolean canResetAll = transaction.getStartScn().compareTo(fromScn) >= 0
                && entries.stream().noneMatch(entry -> entry.event() instanceof TruncateEvent);
        if (canResetAll) {
            removeTransactionEvents(transaction);
            resetTransactionToStart(transaction);
            return;
        }

        final Iterator<LogMinerEventEntry> iterator = entries.iterator();
        while (iterator.hasNext()) {
            final LogMinerEventEntry entry = iterator.next();
            if (!(entry.event() instanceof TruncateEvent) && entry.event().getScn().compareTo(fromScn) >= 0) {
                iterator.remove();
                transactionEvents--;
            }
        }
    }

    @Override
    public void syncTransaction(MemoryTransaction transaction) {
        // Changing the heap instance is sufficient, therefore this is a no-op
    }
}
