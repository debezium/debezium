/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.oracle.logminer.buffered.memory;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.IntPredicate;
import java.util.stream.Stream;

import io.debezium.connector.oracle.logminer.buffered.AbstractLogMinerTransactionCache;
import io.debezium.connector.oracle.logminer.buffered.LogMinerTransactionCache;
import io.debezium.connector.oracle.logminer.events.LogMinerEvent;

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
    public void forEachEventFiltered(MemoryTransaction transaction, IntPredicate positionFilter, InterruptiblePredicate<LogMinerEvent> predicate)
            throws InterruptedException {
        final var events = eventsByTransactionId.get(transaction.getTransactionId());
        if (events != null) {
            for (int position = 0; position < events.size(); position++) {
                if (positionFilter.test(position) && !predicate.test(events.get(position).event())) {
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
        super.addTransactionEvent(transaction, eventKey, event);

        List<LogMinerEventEntry> entries = eventsByTransactionId.computeIfAbsent(transaction.getTransactionId(), (id) -> new ArrayList<>());
        entries.add(new LogMinerEventEntry(eventKey, event));
        transactionEvents++;
    }

    @Override
    public void removeTransactionEvents(MemoryTransaction transaction) {
        super.removeTransactionEvents(transaction);

        final List<LogMinerEventEntry> entries = eventsByTransactionId.remove(transaction.getTransactionId());
        if (entries != null) {
            transactionEvents -= entries.size();
        }
    }

    @Override
    public boolean containsTransactionEvent(MemoryTransaction transaction, int eventKey) {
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
        super.clear();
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
    public void syncTransaction(MemoryTransaction transaction) {
        // Changing the heap instance is sufficient, therefore this is a no-op
    }
}
